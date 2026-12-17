import Foundation
import Observation
import Core
import Downloader
import Library
import Sourcing

/// Постоянная очередь загрузок (план 09, решение 4). Задачи `download_job` переживают перезапуск и качаются по три
/// через ту же доску сохранений (группа «download-jobs»). Сеть и подобное — повтор через 30 и 120 с, третий сбой
/// окончательный; «нет места» — пауза всей очереди с причиной. Бот-проверка YouTube — не сбой задачи: она откладывается
/// на 30 мин (`YouTubeBlock.windowSeconds`) без траты попыток, а пока стоит пауза сети, задачи YouTube не берутся.
/// Внутренности Downloader не тронуты.
@MainActor
@Observable
public final class DownloadJobs {
    public static let group = SaveRouter.backgroundGroup
    public static let window = 3
    public static let noSpaceMessage = "Загрузки на паузе: на телефоне кончилось место. Освободи место и нажми «Продолжить»"

    public private(set) var counts = DownloadJobCounts()
    public private(set) var paused: Bool
    private static let pauseKey = "downloadJobs.userPaused"
    @ObservationIgnored private let defaults: UserDefaults?
    /// Ближайший повтор после сбоя.
    public private(set) var nextRetry: Date?
    public private(set) var error: String?

    @ObservationIgnored private let store: LibraryStore
    @ObservationIgnored private let board: SaveBoard
    @ObservationIgnored private let now: @Sendable () -> Date
    /// До какого времени YouTube не пускает сеть (`YouTubeBlock.blockedUntil`); nil — не стоит.
    @ObservationIgnored private let youtubeBlockedUntil: @Sendable () -> Date?
    /// Можно ли при паузе YouTube сохранить задачу YouTube с Яндекса (вход есть, Плюс не отсутствует): тогда задачи
    /// YouTube берутся и `SaveRouter` решает — Яндекс или отсрочка.
    @ObservationIgnored private let yandexCanRescue: @Sendable () -> Bool
    @ObservationIgnored private var inFlight: Set<String> = []
    @ObservationIgnored private var pumping = false
    @ObservationIgnored private var pumpAgain = false
    @ObservationIgnored private var wake: Task<Void, Never>?

    /// Создаётся ПОСЛЕ LibraryLists: прежний `board.onFinish` (списки) зовётся первым, этот — следом.
    public init(store: LibraryStore, board: SaveBoard, defaults: UserDefaults? = nil,
                now: @escaping @Sendable () -> Date = { Date() },
                youtubeBlockedUntil: @escaping @Sendable () -> Date? = { nil },
                yandexCanRescue: @escaping @Sendable () -> Bool = { false }) {
        self.defaults = defaults
        // Старая версия не запоминала «Стоп». Не запускаем остаток старой очереди без согласия.
        if let defaults, defaults.object(forKey: Self.pauseKey) == nil {
            defaults.set(((try? store.downloadJobCounts().left) ?? 1) > 0, forKey: Self.pauseKey)
        }
        self.paused = defaults?.bool(forKey: Self.pauseKey) ?? false
        self.yandexCanRescue = yandexCanRescue
        self.store = store
        self.board = board
        self.now = now
        self.youtubeBlockedUntil = youtubeBlockedUntil
        let previous = board.onFinish
        board.onFinish = { [weak self] id, outcome in
            previous?(id, outcome)
            self?.finished(id, outcome)
        }
    }

    /// Идёт пауза сети YouTube: фоновая сеть к нему молчит (задачи YouTube ждут, ссылки заранее не добываются).
    public var isYouTubeBlocked: Bool { youtubeBlockedUntil() != nil }

    /// Запуск приложения: оборванные — снова в очереди, насос.
    public func start() async {
        let date = now()
        await perform { try $0.requeueActiveDownloadJobs(at: date) }
        await pump()
    }

    /// Добрать задачи до окна. Один насос за раз; позвали во время работы — ещё круг.
    public func pump() async {
        guard !pumping else {
            pumpAgain = true
            return
        }
        pumping = true
        repeat {
            pumpAgain = false
            let free = Self.window - inFlight.count
            if !paused, free > 0 {
                let date = now()
                let excluding: Set<Provider> = isYouTubeBlocked && !yandexCanRescue() ? [.youtube] : []
                if let jobs = await perform({ try $0.takeDownloadJobs(limit: free, now: date, excluding: excluding) }) {
                    // Пока база выдавала задачи, пользователь мог нажать «Стоп».
                    if paused {
                        for job in jobs { close(job.pending.candidate.id, .stopped) }
                    } else {
                        send(jobs)
                    }
                }
            }
        } while pumpAgain
        pumping = false
        await refresh()
    }

    /// Счёт для экрана и будильник ближайшего повтора.
    public func refresh() async {
        let date = now()
        guard let state = await perform({ (try $0.downloadJobCounts(), try $0.nextDownloadJobRetry(after: date)) })
        else { return }
        counts = state.0
        nextRetry = paused ? nil : state.1
        // Пауза сети YouTube кончится — задачи YouTube надо взять: второй будильник на её конец.
        scheduleWake(paused ? nil : [state.1, youtubeBlockedUntil()].compactMap { $0 }.min())
    }

    /// «Остановить загрузки»: идущие — «Остановлено», новые не берутся до «Продолжить».
    public func stopAll() {
        defaults?.set(true, forKey: Self.pauseKey)
        paused = true
        nextRetry = nil
        scheduleWake(nil)
        board.stop(group: Self.group)
    }

    /// «Продолжить»: остановленные и упавшие из-за места — снова в очереди.
    public func resume() async {
        defaults?.set(false, forKey: Self.pauseKey)
        paused = false
        error = nil
        let date = now()
        await perform { try $0.requeueDownloadJobs(reasons: ["stopped", DownloadFailure.noSpace.rawValue], at: date) }
        await pump()
    }

    /// «Повторить несохранённые»: все упавшие — снова в очереди с нуля.
    public func retryFailed() async {
        error = nil
        let date = now()
        await perform { try $0.requeueDownloadJobs(at: date) }
        await pump()
    }

    // MARK: - Итоги доски

    /// Итог любого сохранения (цепочка `SaveBoard.onFinish`): задача источника закрывается, повторяется или ждёт.
    func finished(_ id: String, _ outcome: SaveOutcome) {
        inFlight.remove(id)
        if case .failed(.noSpace?) = outcome, !paused {
            paused = true
            error = Self.noSpaceMessage
            board.stop(group: Self.group)
        }
        close(id, Self.jobOutcome(outcome))
    }

    nonisolated static func jobOutcome(_ outcome: SaveOutcome) -> DownloadJobOutcome {
        switch outcome {
        case .saved: .done
        case .stopped: .stopped
        case .failed(.youtubeBlocked?):
            .deferred(reason: DownloadFailure.youtubeBlocked.rawValue, delay: YouTubeBlock.windowSeconds)
        case .failed(let failure):
            .failed(reason: failure?.rawValue ?? "interrupted", retryable: isRetryable(failure))
        }
    }

    /// Сеть, источник, битый файл, запись, извлечение YouTube, оборвалось — может пройти со второго раза.
    nonisolated static func isRetryable(_ failure: DownloadFailure?) -> Bool {
        switch failure {
        case nil, .network?, .sourceUnavailable?, .corruptSource?, .commitFailed?, .youtubeExtraction?, .youtubeBlocked?: true
        default: false
        }
    }

    // MARK: - Внутри

    private func send(_ jobs: [DownloadJob]) {
        var queued: [Candidate] = []
        for job in jobs {
            let candidate = job.pending.candidate
            if board.isSaved(candidate) {
                close(candidate.id, .done)                     // уже в библиотеке — качать нечего
            } else {
                inFlight.insert(candidate.id)
                if job.isRestore { board.markRestored(candidate) }   // данные пришли готовыми: без распознавания
                queued.append(candidate)
            }
        }
        if !queued.isEmpty { board.saveAll(queued, group: Self.group) }
    }

    private func close(_ id: String, _ outcome: DownloadJobOutcome) {
        guard let source = SourceKey(id) else { return }
        let date = now()
        Task {
            await perform { try $0.finishDownloadJob(provider: source.provider, providerID: source.providerID, outcome,
                                                     at: date) }
            await pump()
        }
    }

    /// Один будильник на ближайший повтор в будущем (наступившие берёт насос по ходу — без холостого круга).
    private func scheduleWake(_ next: Date?) {
        wake?.cancel()
        wake = nil
        guard let next else { return }
        let delay = max(0, next.timeIntervalSince(now()))
        wake = Task { [weak self] in
            try? await Task.sleep(for: .seconds(delay))
            guard !Task.isCancelled else { return }
            await self?.pump()
        }
    }

    @discardableResult
    private func perform<T: Sendable>(_ work: @escaping @Sendable (LibraryStore) throws -> T) async -> T? {
        let store = self.store
        do {
            return try await Task.detached(priority: .utility) { try work(store) }.value
        } catch {
            self.error = ErrorText.describe(error, failed: "Очередь загрузок не обновилась")
            return nil
        }
    }
}
