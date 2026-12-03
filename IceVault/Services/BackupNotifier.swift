import Foundation
@preconcurrency import UserNotifications

/// What a headless (scheduled) backup run should report and how the process should exit.
enum HeadlessBackupOutcome: Equatable {
    case completed
    case completedWithWarnings([String])
    case failed(String)

    var exitCode: Int32 {
        switch self {
        case .completed, .completedWithWarnings:
            return 0
        case .failed:
            return 1
        }
    }

    /// Decides the outcome from the history entry of *this* run.
    /// A `nil` entry means no backup ran (for example, the SSO login expired), which is a failure.
    static func evaluate(entry: BackupHistoryEntry?, authenticationPromptMessage: String?) -> HeadlessBackupOutcome {
        guard let entry else {
            let reason = authenticationPromptMessage?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
            return .failed(reason.isEmpty ? "Backup did not start." : "Backup did not start: \(reason)")
        }

        switch entry.status {
        case .completed:
            return entry.warnings.isEmpty ? .completed : .completedWithWarnings(entry.warnings)
        case .failed:
            let error = entry.error?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
            return .failed(error.isEmpty ? "Unknown backup error." : error)
        case .idle, .scanning, .uploading:
            return .failed("Backup ended in an unexpected state (\(entry.status.rawValue)).")
        }
    }

    /// The notification to show for this outcome, or `nil` when there is nothing to tell the user.
    var notification: (title: String, body: String)? {
        switch self {
        case .completed:
            return nil
        case .completedWithWarnings(let warnings):
            return ("IceVault: backup finished with warnings", warnings.joined(separator: " "))
        case .failed(let message):
            return ("IceVault: scheduled backup failed", message)
        }
    }
}

protocol BackupNotifying: Sendable {
    func notify(identifier: String, title: String, body: String) async
}

/// Posts macOS notifications about backup results. Does nothing outside an app bundle (e.g. `swift run`).
struct UserNotificationBackupNotifier: BackupNotifying {
    static var isSupported: Bool {
        let mainBundle = Bundle.main
        guard mainBundle.bundleURL.pathExtension.caseInsensitiveCompare("app") == .orderedSame else {
            return false
        }
        let packageType = mainBundle.object(forInfoDictionaryKey: "CFBundlePackageType") as? String
        return packageType == "APPL"
    }

    func notify(identifier: String, title: String, body: String) async {
        guard Self.isSupported else {
            return
        }

        let center = UNUserNotificationCenter.current()
        let settings = await center.notificationSettings()
        switch settings.authorizationStatus {
        case .authorized, .provisional:
            break
        default:
            return
        }

        let content = UNMutableNotificationContent()
        content.title = title
        content.body = body
        content.sound = .default

        let request = UNNotificationRequest(identifier: identifier, content: content, trigger: nil)
        try? await center.add(request)
    }
}
