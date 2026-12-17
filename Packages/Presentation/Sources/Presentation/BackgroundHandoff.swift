import Foundation
import Observation
import Core
import Downloader
import Library
import Sourcing

/// План 05b: загрузки очереди докачиваются в фоне. Приложение уходит с экрана (или система будит его событиями
/// фоновой сессии) — идущие сохранения YouTube и ближайшие задачи очереди отдаются `BackgroundFetcher`: их байты
/// качает система, готовые куски ложатся в общее хранилище. Запись докачалась — задача очереди готова к упаковке
/// сразу (без ожидания повтора), насос её берёт, `storedStream` упаковывает без сети.
@MainActor
@Observable
public final class BackgroundHandoff {
    /// Сколько задач очереди сверх идущих отдаётся за раз: resolve каждой ≈ 1–3 с, в отсрочку ≈ 30 с влезает.
    public nonisolated static let lookahead = 6

    /// Треки, чьи куски сейчас у системы («Докачается в фоне»).
    public private(set) var inBackground = 0
    /// Треки, которые фон не докачал (их возьмёт обычный путь, когда приложение откроют).
    public private(set) var failedCount = 0
    /// Причина последнего сбоя по-русски.
    public private(set) var lastFailure: String?

    @ObservationIgnored private let store: LibraryStore
    @ObservationIgnored private let board: SaveBoard
    @ObservationIgnored private let jobs: DownloadJobs
    @ObservationIgnored private let fetcher: BackgroundFetcher
    @ObservationIgnored private let live: @Sendable (String) -> ByteSource?
    @ObservationIgnored private let resolve: @Sendable (Candidate) async throws -> ByteSource?
    /// Идущая отдача; позвали во время неё — её флаги складываются с новыми, и она делает ещё круг.
    @ObservationIgnored private var current: Task<Void, Never>?
    @ObservationIgnored private var wanted: (lookahead: Bool, resolve: Bool)?
    @ObservationIgnored private var warming = false

    /// Создаётся ПОСЛЕ `DownloadJobs`: итог доски — сначала спискам и очереди, потом сюда (снять закрепление).
    /// live — живая ссылка видео из хранилища; resolve — ссылка Opus строки (nil — Opus нет, фон не возьмёт).
    public init(store: LibraryStore, board: SaveBoard, jobs: DownloadJobs, fetcher: BackgroundFetcher,
                live: @escaping @Sendable (String) -> ByteSource?,
                resolve: @escaping @Sendable (Candidate) async throws -> ByteSource?) {
        self.store = store
        self.board = board
        self.jobs = jobs
        self.fetcher = fetcher
        self.live = live
        self.resolve = resolve
        let previous = board.onFinish
        board.onFinish = { [weak self] id, outcome in
            previous?(id, outcome)
            self?.finished(id, outcome)
        }
        fetcher.onChange { [weak self] in Task { @MainActor in self?.refresh() } }
        fetcher.onComplete { [weak self] id in Task { @MainActor in await self?.arrived(id) } }
    }

    /// Запуск: куски, которые система качает с прошлого раза, — снова «в фоне».
    public func restore() async {
        await fetcher.restore()
        if jobs.paused { stopAll() }
        refresh()
    }

    /// Отдать в фон идущие сохранения YouTube и (lookahead) ближайшие задачи очереди. resolve — добывать ссылку
    /// тем, у кого живой нет; без него отдача мгновенна (уход с экрана: задачи, поставленные ещё не из фона, система
    /// не откладывает; срок `BGProcessingTask`). Очередь на паузе («Остановить загрузки», нет места) — ничего.
    /// Позвали во время работы — флаги складываются, ещё круг; вернётся, когда кончится и он.
    public func handOff(lookahead: Bool = true, resolve: Bool = true) async {
        let previous = wanted
        wanted = (lookahead || (previous?.lookahead ?? false), resolve || (previous?.resolve ?? false))
        if let current {
            await current.value
            return
        }
        let task = Task { @MainActor in
            while let want = self.wanted {
                self.wanted = nil
                if !self.jobs.paused { await self.handOffOnce(lookahead: want.lookahead, resolve: want.resolve) }
            }
            self.current = nil
            self.refresh()
        }
        current = task
        await task.value
    }

    /// На переднем плане, заранее: ссылки ближайших задач очереди — в их записи. Отдача при уходе с экрана тогда
    /// мгновенна и не из фона, а сохранение берёт ту же ссылку без второго resolve.
    public func warmLinks() async {
        guard !warming, !jobs.paused, !jobs.isYouTubeBlocked else { return }   // пауза сети YouTube: ссылки заранее — не ходим
        warming = true
        defer { warming = false }
        let peeked = await perform { try $0.peekDownloadJobs(limit: Self.lookahead) } ?? []
        for candidate in peeked.map(\.candidate) where candidate.provider == .youtube {
            guard !jobs.paused, !board.isSaved(candidate), live(candidate.providerID) == nil,
                  let source = try? await resolve(candidate) else { continue }
            fetcher.remember(source)
        }
    }

    /// Дождаться, пока доведутся итоги кусков (обновления ссылок, повторы): потом — completion handler событий.
    public func settle() async {
        await fetcher.settle()
    }

    /// «Остановить загрузки»: куски у системы отменяются (скачанное остаётся в хранилище).
    public func stopAll() {
        fetcher.cancel(candidateIDs: nil)
        refresh()
    }

    /// Причина сбоя фона по-русски: задача остаётся в очереди и докачается обычным путём.
    public nonisolated static func message(_ failure: BackgroundFailure) -> String {
        switch failure {
        case .linkExpired: "Ссылка YouTube истекла — докачаю, когда откроешь приложение"
        case .network: "Сеть пропала в фоне — докачаю, когда откроешь приложение"
        case .http(let code): "YouTube ответил ошибкой \(code) — докачаю, когда откроешь приложение"
        case .badResponse: "YouTube прислал не тот кусок — докачаю, когда откроешь приложение"
        case .disk: DownloadFailure.noSpace.messageRU
        }
    }

    // MARK: - Внутри

    /// Идущие — все; из очереди — до `lookahead` тех, кому правда нужна сеть: докачанные целиком (ждут слота
    /// упаковки) не в счёт, иначе цепочка фона встала бы на них.
    private func handOffOnce(lookahead: Bool, resolve allowResolve: Bool) async {
        let running = board.active.filter { $0.provider == .youtube }
        let peeked = lookahead ? await perform { try $0.peekDownloadJobs(limit: Self.lookahead * 3) } ?? [] : []
        let queued = peeked.map(\.candidate).filter { $0.provider == .youtube }
        var seen: Set<String> = []
        var handed = 0
        let inFlight = fetcher.snapshot.inFlight
        for (index, candidate) in (running + queued).enumerated() where seen.insert(candidate.id).inserted {
            let fromQueue = index >= running.count
            if fromQueue, handed >= Self.lookahead { break }
            guard !board.isSaved(candidate), !jobs.paused else { continue }
            if inFlight.contains(candidate.id) {
                if fromQueue { handed += 1 }
                continue
            }
            var source = live(candidate.providerID)
            if source == nil, allowResolve, !(fromQueue && jobs.isYouTubeBlocked) {
                source = try? await resolve(candidate)       // не вышло — возьмёт обычный путь на переднем плане
            }
            guard let source, !jobs.paused else { continue }
            if await fetcher.enqueue(source, candidateID: candidate.id) > 0, fromQueue { handed += 1 }
            if jobs.paused { stopAll(); return }
        }
    }

    /// Запись докачалась в фоне: задача очереди — сразу в работу (повтор не ждёт), насос упакует. Ни задачи, ни
    /// идущего сохранения (уже сохранён, остановлен, не из очереди) — закрепление снимается: запись — обычный кэш.
    private func arrived(_ id: String) async {
        guard let source = SourceKey(id) else { return }
        let date = Date()
        let ready = await perform {
            try $0.readyDownloadJob(provider: source.provider, providerID: source.providerID, at: date)
        } ?? nil
        let waiting = ready == .queued || ready == .active
        if !waiting, board.entry(for: id).status?.isActive != true { fetcher.release(candidateID: id) }
        await jobs.pump()
        refresh()
    }

    /// Итог сохранения: закрепление снято; «Остановлено» — куски этой строки у системы отменяются.
    private func finished(_ id: String, _ outcome: SaveOutcome) {
        if outcome == .stopped {
            fetcher.cancel(candidateIDs: [id])
        }
        fetcher.release(candidateID: id)
        refresh()
    }

    func refresh() {
        let snapshot = fetcher.snapshot
        inBackground = snapshot.inFlight.count
        failedCount = snapshot.failures.count
        lastFailure = snapshot.failures.sorted { $0.key < $1.key }.last.map { Self.message($0.value) }
    }

    @discardableResult
    private func perform<T: Sendable>(_ work: @escaping @Sendable (LibraryStore) throws -> T) async -> T? {
        let store = self.store
        return try? await Task.detached(priority: .utility) { try work(store) }.value
    }
}
