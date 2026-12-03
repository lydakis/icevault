import Darwin
import Foundation

/// An exclusive, cross-process lock held for the whole of a backup run.
/// The scheduled backup and the menu bar app are separate processes that share one inventory database,
/// so without this a "Backup Now" click during a scheduled run would upload the same files twice.
/// The lock is released when the process exits, even if it crashes.
final class BackupRunLock: @unchecked Sendable {
    private let lock = NSLock()
    private var fileDescriptor: Int32

    private init(fileDescriptor: Int32) {
        self.fileDescriptor = fileDescriptor
    }

    deinit {
        release()
    }

    /// Returns `nil` when another backup already holds the lock.
    static func acquire(at url: URL) throws -> BackupRunLock? {
        try FileManager.default.createDirectory(
            at: url.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )

        let descriptor = open(url.path, O_RDWR | O_CREAT | O_CLOEXEC, 0o600)
        guard descriptor >= 0 else {
            throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO)
        }

        guard flock(descriptor, LOCK_EX | LOCK_NB) == 0 else {
            let lockError = errno
            close(descriptor)
            if lockError == EWOULDBLOCK {
                return nil
            }
            throw POSIXError(POSIXErrorCode(rawValue: lockError) ?? .EIO)
        }

        return BackupRunLock(fileDescriptor: descriptor)
    }

    func release() {
        lock.lock()
        defer { lock.unlock() }
        guard fileDescriptor >= 0 else {
            return
        }
        flock(fileDescriptor, LOCK_UN)
        close(fileDescriptor)
        fileDescriptor = -1
    }
}
