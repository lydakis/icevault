import CryptoKit
import Foundation

/// Collects files and folders a scan could not read, so a backup can say it is incomplete instead of
/// silently skipping them (macOS privacy protection is the usual cause).
final class ScanIssueCollector: @unchecked Sendable {
    struct Issue: Equatable, Sendable {
        let relativePath: String
        let reason: String
    }

    static let maximumRecordedIssues = 20

    private let lock = NSLock()
    private var recordedIssues: [Issue] = []
    private var totalCount = 0
    private var rootUnreadableReason: String?

    var issues: [Issue] {
        lock.withLock { recordedIssues }
    }

    var count: Int {
        lock.withLock { totalCount }
    }

    var isEmpty: Bool {
        count == 0
    }

    /// Non-nil when the source folder itself could not be read, which means nothing was backed up.
    var rootUnreadable: String? {
        lock.withLock { rootUnreadableReason }
    }

    func record(relativePath: String, error: Error, isRoot: Bool = false) {
        let reason = Self.describe(error)
        lock.withLock {
            totalCount += 1
            if isRoot {
                rootUnreadableReason = reason
            }
            if recordedIssues.count < Self.maximumRecordedIssues {
                recordedIssues.append(Issue(relativePath: relativePath, reason: reason))
            }
        }
    }

    /// One-line summary for backup history, or `nil` when nothing was skipped.
    func summary() -> String? {
        let (count, samples) = lock.withLock { (totalCount, recordedIssues) }
        guard count > 0 else {
            return nil
        }

        let examples = samples.prefix(3).map { $0.relativePath.isEmpty ? "(source folder)" : $0.relativePath }
        let noun = count == 1 ? "item" : "items"
        var message = "\(count.formatted(.number.grouping(.automatic))) \(noun) could not be read and were not backed up"
        if !examples.isEmpty {
            message += " (for example: \(examples.joined(separator: ", ")))"
        }
        message += ". If these are in Documents, Desktop, Photos or another protected folder, give IceVault Full Disk Access in System Settings > Privacy & Security."
        return message
    }

    private static func describe(_ error: Error) -> String {
        let nsError = error as NSError
        if let underlying = nsError.userInfo[NSUnderlyingErrorKey] as? NSError,
           underlying.domain == NSPOSIXErrorDomain {
            return String(cString: strerror(Int32(underlying.code)))
        }
        return nsError.localizedDescription
    }
}

/// User-configured exclude patterns, matched against paths relative to the source folder.
/// A pattern without a slash (`node_modules`, `*.tmp`) matches a file or folder name at any depth.
/// A pattern with a slash (`Library/Caches`) matches a path from the source folder down.
struct ExclusionMatcher: Equatable, Sendable {
    let patterns: [String]

    init(patterns: [String]) {
        self.patterns = patterns
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines) }
            .map { $0.hasPrefix("/") ? String($0.dropFirst()) : $0 }
            .map { $0.hasSuffix("/") ? String($0.dropLast()) : $0 }
            .filter { !$0.isEmpty }
    }

    var isEmpty: Bool {
        patterns.isEmpty
    }

    /// `relativePath` is the entry's path below the source folder, e.g. `Projects/app/node_modules`.
    func excludes(relativePath: String) -> Bool {
        guard !patterns.isEmpty, !relativePath.isEmpty else {
            return false
        }
        let name = (relativePath as NSString).lastPathComponent
        for pattern in patterns {
            if pattern.contains("/") {
                if fnmatch(pattern, relativePath, FNM_PATHNAME) == 0 {
                    return true
                }
            } else if fnmatch(pattern, name, 0) == 0 {
                return true
            }
        }
        return false
    }
}

class FileScanner: @unchecked Sendable {
    struct InventoryStats: Equatable, Sendable {
        let fileCount: Int
        let totalBytes: Int64

        static let zero = InventoryStats(fileCount: 0, totalBytes: 0)

        func adding(_ other: InventoryStats) -> InventoryStats {
            InventoryStats(
                fileCount: fileCount + other.fileCount,
                totalBytes: totalBytes + other.totalBytes
            )
        }
    }

    private static let resourceKeys: Set<URLResourceKey> = [
        .isDirectoryKey,
        .isRegularFileKey,
        .isSymbolicLinkKey,
        .fileSizeKey,
        .contentModificationDateKey
    ]

    private let fileManager: FileManager

    init(fileManager: FileManager = .default) {
        self.fileManager = fileManager
    }

    func scan(
        sourceRoot: String,
        onRecord: (FileRecord) throws -> Void
    ) throws {
        try scan(
            sourceRoot: sourceRoot,
            includeHiddenFiles: true,
            onRecord: onRecord
        )
    }

    func scan(
        sourceRoot: String,
        includeHiddenFiles: Bool,
        onRecord: (FileRecord) throws -> Void
    ) throws {
        let rootURL = URL(fileURLWithPath: sourceRoot, isDirectory: true).standardizedFileURL

        try scanDirectory(
            at: rootURL,
            rootURL: rootURL,
            sourceRoot: sourceRoot,
            keys: Self.resourceKeys,
            includeHiddenFiles: includeHiddenFiles,
            onRecord: onRecord
        )
    }

    func scan(
        sourceRoot: String,
        onRecord: @escaping (FileRecord) async throws -> Void
    ) async throws {
        try await scan(
            sourceRoot: sourceRoot,
            includeHiddenFiles: true,
            onRecord: onRecord
        )
    }

    func scan(
        sourceRoot: String,
        includeHiddenFiles: Bool,
        onRecord: @escaping (FileRecord) async throws -> Void
    ) async throws {
        let rootURL = URL(fileURLWithPath: sourceRoot, isDirectory: true).standardizedFileURL

        try await scanDirectory(
            at: rootURL,
            rootURL: rootURL,
            sourceRoot: sourceRoot,
            keys: Self.resourceKeys,
            includeHiddenFiles: includeHiddenFiles,
            onRecord: onRecord
        )
    }

    func scan(sourceRoot: String) throws -> [FileRecord] {
        try scan(sourceRoot: sourceRoot, includeHiddenFiles: true)
    }

    func scan(sourceRoot: String, includeHiddenFiles: Bool) throws -> [FileRecord] {
        var records: [FileRecord] = []
        try scan(sourceRoot: sourceRoot, includeHiddenFiles: includeHiddenFiles) { record in
            records.append(record)
        }

        return records.sorted { lhs, rhs in
            lhs.relativePath.localizedStandardCompare(rhs.relativePath) == .orderedAscending
        }
    }

    func scanMetadata(
        sourceRoot: String,
        onRecord: @escaping (FileRecord) async throws -> Void
    ) async throws {
        try await scanMetadata(
            sourceRoot: sourceRoot,
            includeHiddenFiles: true,
            onRecord: onRecord
        )
    }

    func scanMetadata(
        sourceRoot: String,
        includeHiddenFiles: Bool,
        exclusions: ExclusionMatcher? = nil,
        issues: ScanIssueCollector? = nil,
        onRecord: @escaping (FileRecord) async throws -> Void
    ) async throws {
        let rootURL = URL(fileURLWithPath: sourceRoot, isDirectory: true).standardizedFileURL

        try await scanDirectoryMetadata(
            at: rootURL,
            rootURL: rootURL,
            sourceRoot: sourceRoot,
            keys: Self.resourceKeys,
            includeHiddenFiles: includeHiddenFiles,
            exclusions: exclusions,
            issues: issues,
            onRecord: onRecord
        )
    }

    func sha256Hex(for fileURL: URL) throws -> String {
        try Self.sha256Hex(for: fileURL)
    }

    func inventoryStats(
        sourceRoot: String,
        abortCheck: (() throws -> Void)? = nil
    ) throws -> InventoryStats {
        try inventoryStats(
            sourceRoot: sourceRoot,
            includeHiddenFiles: true,
            abortCheck: abortCheck
        )
    }

    func inventoryStats(
        sourceRoot: String,
        includeHiddenFiles: Bool,
        exclusions: ExclusionMatcher? = nil,
        abortCheck: (() throws -> Void)? = nil
    ) throws -> InventoryStats {
        let rootURL = URL(fileURLWithPath: sourceRoot, isDirectory: true).standardizedFileURL
        return try inventoryStats(
            at: rootURL,
            rootURL: rootURL,
            keys: Self.resourceKeys,
            includeHiddenFiles: includeHiddenFiles,
            exclusions: exclusions,
            abortCheck: abortCheck
        )
    }

    private func shouldSkip(fileURL: URL, includeHiddenFiles: Bool) -> Bool {
        if fileURL.lastPathComponent == ".DS_Store" {
            return true
        }

        if includeHiddenFiles {
            return false
        }

        return fileURL.lastPathComponent.hasPrefix(".")
    }

    private func inventoryStats(
        at directoryURL: URL,
        rootURL: URL,
        keys: Set<URLResourceKey>,
        includeHiddenFiles: Bool,
        exclusions: ExclusionMatcher?,
        abortCheck: (() throws -> Void)?
    ) throws -> InventoryStats {
        try abortCheck?()

        let entries: [URL]
        do {
            entries = try fileManager.contentsOfDirectory(
                at: directoryURL,
                includingPropertiesForKeys: Array(keys),
                options: []
            )
        } catch {
            // Ignore inaccessible directories so one folder doesn't fail the whole scan.
            return .zero
        }

        var stats = InventoryStats.zero

        for entryURL in entries {
            try abortCheck?()

            if shouldSkip(fileURL: entryURL, includeHiddenFiles: includeHiddenFiles) {
                continue
            }
            if let exclusions, exclusions.excludes(relativePath: relativePath(of: entryURL, from: rootURL)) {
                continue
            }

            let values: URLResourceValues
            do {
                values = try entryURL.resourceValues(forKeys: keys)
            } catch {
                continue
            }

            if values.isDirectory == true {
                if values.isSymbolicLink == true {
                    continue
                }
                let nestedStats = try inventoryStats(
                    at: entryURL,
                    rootURL: rootURL,
                    keys: keys,
                    includeHiddenFiles: includeHiddenFiles,
                    exclusions: exclusions,
                    abortCheck: abortCheck
                )
                stats = stats.adding(nestedStats)
                continue
            }

            guard values.isRegularFile == true else {
                continue
            }

            let fileSize = Int64(values.fileSize ?? 0)
            stats = stats.adding(
                InventoryStats(
                    fileCount: 1,
                    totalBytes: max(fileSize, 0)
                )
            )
        }

        return stats
    }

    private func scanDirectory(
        at directoryURL: URL,
        rootURL: URL,
        sourceRoot: String,
        keys: Set<URLResourceKey>,
        includeHiddenFiles: Bool,
        onRecord: (FileRecord) throws -> Void
    ) throws {
        let entries: [URL]
        do {
            entries = try fileManager.contentsOfDirectory(
                at: directoryURL,
                includingPropertiesForKeys: Array(keys),
                options: []
            )
        } catch {
            // Ignore inaccessible directories so one folder doesn't fail the whole scan.
            return
        }

        let sortedEntries = entries.sorted { lhs, rhs in
            lhs.lastPathComponent.localizedStandardCompare(rhs.lastPathComponent) == .orderedAscending
        }

        for entryURL in sortedEntries {
            if shouldSkip(fileURL: entryURL, includeHiddenFiles: includeHiddenFiles) {
                continue
            }

            let values: URLResourceValues
            do {
                values = try entryURL.resourceValues(forKeys: keys)
            } catch {
                continue
            }

            if values.isDirectory == true {
                if values.isSymbolicLink == true {
                    continue
                }
                try scanDirectory(
                    at: entryURL,
                    rootURL: rootURL,
                    sourceRoot: sourceRoot,
                    keys: keys,
                    includeHiddenFiles: includeHiddenFiles,
                    onRecord: onRecord
                )
                continue
            }

            guard values.isRegularFile == true else {
                continue
            }

            let relativePath = self.relativePath(of: entryURL, from: rootURL)
            let modifiedAt = values.contentModificationDate ?? Date.distantPast
            let fileSize = Int64(values.fileSize ?? 0)
            guard let sha256 = try? Self.sha256Hex(for: entryURL) else {
                continue
            }

            try onRecord(
                FileRecord(
                    sourcePath: sourceRoot,
                    relativePath: relativePath,
                    fileSize: fileSize,
                    modifiedAt: modifiedAt,
                    sha256: sha256,
                    glacierKey: "",
                    uploadedAt: nil,
                    storageClass: FileRecord.deepArchiveStorageClass
                )
            )
        }
    }

    private func scanDirectoryMetadata(
        at directoryURL: URL,
        rootURL: URL,
        sourceRoot: String,
        keys: Set<URLResourceKey>,
        includeHiddenFiles: Bool,
        exclusions: ExclusionMatcher?,
        issues: ScanIssueCollector?,
        onRecord: @escaping (FileRecord) async throws -> Void
    ) async throws {
        let entries: [URL]
        do {
            entries = try fileManager.contentsOfDirectory(
                at: directoryURL,
                includingPropertiesForKeys: Array(keys),
                options: []
            )
        } catch {
            // Keep going so one folder doesn't fail the whole scan, but record it so the backup
            // is reported as incomplete instead of silently skipping the folder.
            let directoryRelativePath = relativePath(of: directoryURL, from: rootURL)
            issues?.record(
                relativePath: directoryRelativePath,
                error: error,
                isRoot: directoryRelativePath.isEmpty
            )
            return
        }

        let sortedEntries = entries.sorted { lhs, rhs in
            lhs.lastPathComponent.localizedStandardCompare(rhs.lastPathComponent) == .orderedAscending
        }

        for entryURL in sortedEntries {
            if shouldSkip(fileURL: entryURL, includeHiddenFiles: includeHiddenFiles) {
                continue
            }
            if let exclusions, exclusions.excludes(relativePath: relativePath(of: entryURL, from: rootURL)) {
                continue
            }

            let values: URLResourceValues
            do {
                values = try entryURL.resourceValues(forKeys: keys)
            } catch {
                issues?.record(relativePath: relativePath(of: entryURL, from: rootURL), error: error)
                continue
            }

            if values.isDirectory == true {
                if values.isSymbolicLink == true {
                    continue
                }
                try await scanDirectoryMetadata(
                    at: entryURL,
                    rootURL: rootURL,
                    sourceRoot: sourceRoot,
                    keys: keys,
                    includeHiddenFiles: includeHiddenFiles,
                    exclusions: exclusions,
                    issues: issues,
                    onRecord: onRecord
                )
                continue
            }

            guard values.isRegularFile == true else {
                continue
            }

            let relativePath = self.relativePath(of: entryURL, from: rootURL)
            let modifiedAt = values.contentModificationDate ?? Date.distantPast
            let fileSize = Int64(values.fileSize ?? 0)

            try await onRecord(
                FileRecord(
                    sourcePath: sourceRoot,
                    relativePath: relativePath,
                    fileSize: fileSize,
                    modifiedAt: modifiedAt,
                    sha256: "",
                    glacierKey: "",
                    uploadedAt: nil,
                    storageClass: FileRecord.deepArchiveStorageClass
                )
            )
        }
    }

    private func scanDirectory(
        at directoryURL: URL,
        rootURL: URL,
        sourceRoot: String,
        keys: Set<URLResourceKey>,
        includeHiddenFiles: Bool,
        onRecord: @escaping (FileRecord) async throws -> Void
    ) async throws {
        let entries: [URL]
        do {
            entries = try fileManager.contentsOfDirectory(
                at: directoryURL,
                includingPropertiesForKeys: Array(keys),
                options: []
            )
        } catch {
            // Ignore inaccessible directories so one folder doesn't fail the whole scan.
            return
        }

        let sortedEntries = entries.sorted { lhs, rhs in
            lhs.lastPathComponent.localizedStandardCompare(rhs.lastPathComponent) == .orderedAscending
        }

        for entryURL in sortedEntries {
            if shouldSkip(fileURL: entryURL, includeHiddenFiles: includeHiddenFiles) {
                continue
            }

            let values: URLResourceValues
            do {
                values = try entryURL.resourceValues(forKeys: keys)
            } catch {
                continue
            }

            if values.isDirectory == true {
                if values.isSymbolicLink == true {
                    continue
                }
                try await scanDirectory(
                    at: entryURL,
                    rootURL: rootURL,
                    sourceRoot: sourceRoot,
                    keys: keys,
                    includeHiddenFiles: includeHiddenFiles,
                    onRecord: onRecord
                )
                continue
            }

            guard values.isRegularFile == true else {
                continue
            }

            let relativePath = self.relativePath(of: entryURL, from: rootURL)
            let modifiedAt = values.contentModificationDate ?? Date.distantPast
            let fileSize = Int64(values.fileSize ?? 0)
            guard let sha256 = try? Self.sha256Hex(for: entryURL) else {
                continue
            }

            try await onRecord(
                FileRecord(
                    sourcePath: sourceRoot,
                    relativePath: relativePath,
                    fileSize: fileSize,
                    modifiedAt: modifiedAt,
                    sha256: sha256,
                    glacierKey: "",
                    uploadedAt: nil,
                    storageClass: FileRecord.deepArchiveStorageClass
                )
            )
        }
    }

    private func relativePath(of fileURL: URL, from rootURL: URL) -> String {
        let rootPath = rootURL.path
        let filePath = fileURL.standardizedFileURL.path

        guard filePath.hasPrefix(rootPath) else {
            return fileURL.lastPathComponent
        }

        let startIndex = filePath.index(filePath.startIndex, offsetBy: rootPath.count)
        let suffix = filePath[startIndex...]
        if suffix.hasPrefix("/") {
            return String(suffix.dropFirst())
        }

        return String(suffix)
    }

    private static func sha256Hex(for fileURL: URL) throws -> String {
        let handle = try FileHandle(forReadingFrom: fileURL)
        defer {
            try? handle.close()
        }

        var hasher = SHA256()
        let chunkSize = 1024 * 1024

        while true {
            // `FileHandle` and Foundation can produce autoreleased NSData-backed chunks.
            // Drain per-iteration to keep hashing very large files memory-bounded.
            let chunk = try autoreleasepool {
                try handle.read(upToCount: chunkSize) ?? Data()
            }
            if chunk.isEmpty {
                break
            }
            hasher.update(data: chunk)
        }

        return hasher.finalize().map { String(format: "%02x", $0) }.joined()
    }
}
