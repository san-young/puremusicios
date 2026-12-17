import Foundation
import Library
import Presentation
import Sourcing

/// План 09: постоянная очередь загрузок и переезд из Яндекс Музыки. Здесь — сборка и запуск; в `AppModel.swift`
/// только два свойства и два вызова.
extension AppModel {
    /// Очередь создаётся ПОСЛЕ списков: её итог доски идёт следом за их итогом (цепочка `SaveBoard.onFinish`).
    /// Импорт ищет в «Песнях» YouTube Music; строка, сохранённая с другого источника, кладётся по псевдониму.
    static func makeYandexImport(store: LibraryStore, board: SaveBoard, source: YouTubeSource,
                                 sources: SourceStack) -> (jobs: DownloadJobs, importer: YandexImport) {
        // Пауза сети YouTube (бот-проверка): задачи YouTube ждут, остальные источники идут. Спасти задачу YouTube
        // при паузе может Яндекс или SoundCloud (план 30) — тогда окно её берёт (`SaveRouter.runDuringBlock`).
        let block = source.block
        let preferences = sources.preferences
        let jobs = DownloadJobs(store: store, board: board, defaults: .standard, youtubeBlockedUntil: { block.blockedUntil },
                                yandexCanRescue: { preferences.current.isActive(.yandex)
                                    || preferences.current.isActive(.soundcloud) })
        let importer = YandexImport(store: store, jobs: jobs, vault: KeychainTokenVault(), services: .live(youtube: source),
                                    youtubeEnabled: { preferences.current.isEnabled(.youtube) },
                                    yandexAudio: { preferences.current.isActive(.yandex) },
                                    libraryKey: { candidate in sources.aliases.target(of: candidate.id) ?? candidate.id })
        return (jobs, importer)
    }

    /// План 29: токен импорта для загрузок с Яндекса — из Keychain при каждой загрузке; не логируется.
    nonisolated static func yandexToken() -> String? {
        try? KeychainTokenVault().token()
    }

    /// Снимок до импорта: вход есть — Яндекс участвует (Плюс уточнят аккаунт и первая загрузка).
    static func initialYandexAccess() -> YandexAccess {
        yandexToken() == nil ? .signedOut : .ready
    }

    /// Что источник Яндекса узнал о Плюсе и входе — импорту; оттуда подпись «Источников» и снимок настроек.
    func connectYandexAudio() {
        let events = sources.yandexEvents
        let yandex = self.yandex
        Task { @MainActor in
            for await event in events { await yandex.noteAudio(event) }
        }
    }

    /// Запуск: задачи очереди, оборванные вместе с приложением, — снова в путь.
    func startDownloadJobs() {
        let jobs = downloadJobs
        Task { await jobs.start() }
    }
}
