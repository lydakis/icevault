import AppKit
import Darwin
import SwiftUI

@main
struct IceVaultApp: App {
    @StateObject private var appState: AppState

    init() {
        let isHeadlessBackupMode = CommandLine.arguments.contains("--backup")
        let runtimeAppState = AppState(ssoNotificationsEnabled: !isHeadlessBackupMode)
        _appState = StateObject(wrappedValue: runtimeAppState)

        if !isHeadlessBackupMode {
            runtimeAppState.requestNotificationPermissionIfNeeded()
        }

        if isHeadlessBackupMode {
            NSApplication.shared.setActivationPolicy(.prohibited)

            Task { @MainActor in
                let entry = await runtimeAppState.startManualBackup()
                let outcome = HeadlessBackupOutcome.evaluate(
                    entry: entry,
                    authenticationPromptMessage: runtimeAppState.authenticationPromptMessage
                )

                switch outcome {
                case .completed:
                    print("IceVault backup completed.")
                case .completedWithWarnings(let warnings):
                    print("IceVault backup completed with warnings:")
                    for warning in warnings {
                        print("  - \(warning)")
                    }
                case .failed(let message):
                    fputs("IceVault backup failed: \(message)\n", stderr)
                }

                if let notification = outcome.notification {
                    await UserNotificationBackupNotifier().notify(
                        identifier: "icevault.backup.\(entry?.id.uuidString ?? UUID().uuidString)",
                        title: notification.title,
                        body: notification.body
                    )
                }

                exit(outcome.exitCode)
            }
        } else {
            runtimeAppState.startBackupHealthMonitoring()
        }
    }

    var body: some Scene {
        MenuBarExtra("IceVault", systemImage: "snowflake") {
            MenuBarView()
                .environmentObject(appState)
        }
        .menuBarExtraStyle(.window)

        Settings {
            SettingsView()
                .environmentObject(appState)
        }

        Window("Backup History", id: "history") {
            HistoryView()
                .environmentObject(appState)
                .frame(minWidth: 520, minHeight: 360)
                .padding()
        }
    }
}
