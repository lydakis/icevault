import Foundation
import GRDB

final class DatabaseService: @unchecked Sendable {
    typealias ScannedFileConsumer = (FileRecord) throws -> Void
    typealias ScannedFileStream = (_ consume: ScannedFileConsumer) throws -> Void

    private static let metadataTimestampTolerance: TimeInterval = 0.001

    private let dbQueue: DatabaseQueue
    let databaseURL: URL

    init(databaseURL: URL? = nil) throws {
        let resolvedDatabaseURL: URL
        if let databaseURL {
            resolvedDatabaseURL = databaseURL
        } else {
            resolvedDatabaseURL = try Self.defaultDatabaseURL()
        }

        try FileManager.default.createDirectory(
            at: resolvedDatabaseURL.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )

        self.databaseURL = resolvedDatabaseURL
        dbQueue = try DatabaseQueue(path: resolvedDatabaseURL.path)
        try Self.makeMigrator().migrate(dbQueue)
    }

    func insertFile(_ record: inout FileRecord) throws {
        try dbQueue.write { db in
            try record.insert(db)
        }
    }

    func fetchFile(id: Int64) throws -> FileRecord? {
        try dbQueue.read { db in
            try FileRecord.fetchOne(db, key: id)
        }
    }

    func allFiles() throws -> [FileRecord] {
        try dbQueue.read { db in
            try FileRecord
                .order(FileRecord.Columns.sourcePath, FileRecord.Columns.relativePath)
                .fetchAll(db)
        }
    }

    func updateFile(_ record: FileRecord) throws {
        let mutableRecord = record
        try dbQueue.write { db in
            try mutableRecord.update(db)
        }
    }

    /// Updates only the content fields of a record, so it can't overwrite a concurrent scan's other changes.
    func updateFileContentState(id: Int64, fileSize: Int64, modifiedAt: Date, sha256: String) throws {
        let normalizedSHA256 = sha256.trimmingCharacters(in: .whitespacesAndNewlines)
        try dbQueue.write { db in
            try db.execute(
                sql: """
                UPDATE \(FileRecord.databaseTableName)
                SET fileSize = ?, modifiedAt = ?, sha256 = ?
                WHERE id = ?
                """,
                arguments: [fileSize, modifiedAt, normalizedSHA256, id]
            )
        }
    }

    func updateFileSHA256(id: Int64, sha256: String) throws {
        let normalizedSHA256 = sha256.trimmingCharacters(in: .whitespacesAndNewlines)
        try dbQueue.write { db in
            try db.execute(
                sql: """
                UPDATE \(FileRecord.databaseTableName)
                SET sha256 = ?
                WHERE id = ?
                """,
                arguments: [normalizedSHA256, id]
            )
        }
    }

    @discardableResult
    func deleteFile(id: Int64) throws -> Bool {
        try dbQueue.write { db in
            try FileRecord.deleteOne(db, key: id)
        }
    }

    func insertMultipartUpload(_ record: inout MultipartUploadRecord) throws {
        try dbQueue.write { db in
            try record.insert(db)
        }
    }

    func updateCompletedParts(
        id: Int64,
        completedPartsJSON: String,
        lastUpdatedAt: Date = Date()
    ) throws {
        try dbQueue.write { db in
            try db.execute(
                sql: """
                UPDATE \(MultipartUploadRecord.databaseTableName)
                SET completedPartsJSON = ?, lastUpdatedAt = ?
                WHERE id = ?
                """,
                arguments: [completedPartsJSON, lastUpdatedAt, id]
            )
        }
    }

    @discardableResult
    func deleteMultipartUpload(id: Int64) throws -> Bool {
        try dbQueue.write { db in
            try MultipartUploadRecord.deleteOne(db, key: id)
        }
    }

    func pendingMultipartUploads() throws -> [MultipartUploadRecord] {
        try dbQueue.read { db in
            try MultipartUploadRecord
                .order(MultipartUploadRecord.Columns.lastUpdatedAt.desc)
                .fetchAll(db)
        }
    }

    func pendingMultipartUpload(bucket: String, key: String) throws -> MultipartUploadRecord? {
        try dbQueue.read { db in
            try MultipartUploadRecord
                .filter(MultipartUploadRecord.Columns.bucket == bucket)
                .filter(MultipartUploadRecord.Columns.key == key)
                .order(MultipartUploadRecord.Columns.lastUpdatedAt.desc)
                .fetchOne(db)
        }
    }

    func pendingFiles(for sourceRoot: String) throws -> [FileRecord] {
        try dbQueue.read { db in
            try FileRecord
                .filter(FileRecord.Columns.sourcePath == sourceRoot)
                .filter(FileRecord.Columns.uploadedAt == nil)
                .order(FileRecord.Columns.relativePath)
                .fetchAll(db)
        }
    }

    func pendingFiles(for sourceRoot: String, limit: Int) throws -> [FileRecord] {
        let normalizedLimit = max(limit, 0)
        guard normalizedLimit > 0 else {
            return []
        }

        return try dbQueue.read { db in
            try FileRecord
                .filter(FileRecord.Columns.sourcePath == sourceRoot)
                .filter(FileRecord.Columns.uploadedAt == nil)
                .order(FileRecord.Columns.relativePath)
                .limit(normalizedLimit)
                .fetchAll(db)
        }
    }

    func pendingFiles(
        for sourceRoot: String,
        afterRelativePath: String?,
        limit: Int
    ) throws -> [FileRecord] {
        let normalizedLimit = max(limit, 0)
        guard normalizedLimit > 0 else {
            return []
        }

        return try dbQueue.read { db in
            var request = FileRecord
                .filter(FileRecord.Columns.sourcePath == sourceRoot)
                .filter(FileRecord.Columns.uploadedAt == nil)
                .order(FileRecord.Columns.relativePath)
                .limit(normalizedLimit)

            if let afterRelativePath {
                request = request.filter(FileRecord.Columns.relativePath > afterRelativePath)
            }

            return try request.fetchAll(db)
        }
    }

    func pendingFileCount(for sourceRoot: String) throws -> Int {
        try dbQueue.read { db in
            try Int.fetchOne(
                db,
                sql: """
                SELECT COUNT(*)
                FROM \(FileRecord.databaseTableName)
                WHERE sourcePath = ? AND uploadedAt IS NULL
                """,
                arguments: [sourceRoot]
            ) ?? 0
        }
    }

    func pendingTotalBytes(for sourceRoot: String) throws -> Int64 {
        try dbQueue.read { db in
            try Int64.fetchOne(
                db,
                sql: """
                SELECT COALESCE(SUM(fileSize), 0)
                FROM \(FileRecord.databaseTableName)
                WHERE sourcePath = ? AND uploadedAt IS NULL
                """,
                arguments: [sourceRoot]
            ) ?? 0
        }
    }

    func totalBytes(for sourceRoot: String) throws -> Int64 {
        try dbQueue.read { db in
            try Int64.fetchOne(
                db,
                sql: """
                SELECT COALESCE(SUM(fileSize), 0)
                FROM \(FileRecord.databaseTableName)
                WHERE sourcePath = ?
                """,
                arguments: [sourceRoot]
            ) ?? 0
        }
    }

    func uploadedTotalBytes(for sourceRoot: String) throws -> Int64 {
        try dbQueue.read { db in
            try Int64.fetchOne(
                db,
                sql: """
                SELECT COALESCE(SUM(fileSize), 0)
                FROM \(FileRecord.databaseTableName)
                WHERE sourcePath = ? AND uploadedAt IS NOT NULL
                """,
                arguments: [sourceRoot]
            ) ?? 0
        }
    }

    func uploadedFiles(for sourceRoot: String) throws -> [FileRecord] {
        try dbQueue.read { db in
            try FileRecord
                .filter(FileRecord.Columns.sourcePath == sourceRoot)
                .filter(FileRecord.Columns.uploadedAt != nil)
                .order(FileRecord.Columns.relativePath)
                .fetchAll(db)
        }
    }

    func uploadedFiles(
        for sourceRoot: String,
        afterRelativePath: String?,
        limit: Int,
        uploadedBefore: Date? = nil,
        notVerifiedSince: Date? = nil,
        verifiedInBucket: String? = nil
    ) throws -> [FileRecord] {
        try dbQueue.read { db in
            var request = FileRecord
                .filter(FileRecord.Columns.sourcePath == sourceRoot)
                .filter(FileRecord.Columns.uploadedAt != nil)
                .order(FileRecord.Columns.relativePath)
                .limit(max(limit, 0))

            if let afterRelativePath {
                request = request.filter(FileRecord.Columns.relativePath > afterRelativePath)
            }

            if let uploadedBefore {
                request = request.filter(FileRecord.Columns.uploadedAt <= uploadedBefore)
            }

            if let notVerifiedSince {
                // A verification only counts if it is recent and was made against the same bucket.
                var stale = FileRecord.Columns.remoteVerifiedAt == nil
                    || FileRecord.Columns.remoteVerifiedAt < notVerifiedSince
                if let verifiedInBucket {
                    stale = stale
                        || FileRecord.Columns.remoteVerifiedBucket == nil
                        || FileRecord.Columns.remoteVerifiedBucket != verifiedInBucket
                }
                request = request.filter(stale)
            }

            return try request.fetchAll(db)
        }
    }

    func syncScannedFiles(_ scannedFiles: [FileRecord], for sourceRoot: String) throws {
        try syncScannedFiles(for: sourceRoot) { consume in
            for scanned in scannedFiles {
                try consume(scanned)
            }
        }
    }

    func syncScannedFiles(
        for sourceRoot: String,
        streamScannedFiles: ScannedFileStream
    ) throws {
        let scanToken = try beginScan(for: sourceRoot)
        try streamScannedFiles { scanned in
            _ = try syncScannedFile(scanned, for: sourceRoot, scanToken: scanToken)
        }
        try finishScan(for: sourceRoot, scanToken: scanToken)
    }

    func beginScan(for sourceRoot: String) throws -> String {
        let scanToken = UUID().uuidString
        try dbQueue.write { db in
            try db.execute(
                sql: """
                UPDATE \(FileRecord.databaseTableName)
                SET scanToken = NULL
                WHERE sourcePath = ?
                """,
                arguments: [sourceRoot]
            )
        }
        return scanToken
    }

    @discardableResult
    func syncScannedFile(
        _ scanned: FileRecord,
        for sourceRoot: String,
        scanToken: String
    ) throws -> FileRecord? {
        try syncScannedFilesBatch([scanned], for: sourceRoot, scanToken: scanToken).first
    }

    func syncScannedFilesBatch(
        _ scannedFiles: [FileRecord],
        for sourceRoot: String,
        scanToken: String
    ) throws -> [FileRecord] {
        guard !scannedFiles.isEmpty else {
            return []
        }

        return try dbQueue.write { db in
            var pendingRecords: [FileRecord] = []
            pendingRecords.reserveCapacity(scannedFiles.count)

            for scanned in scannedFiles {
                var normalizedScanned = scanned
                normalizedScanned.sourcePath = sourceRoot
                normalizedScanned.scanToken = scanToken
                normalizedScanned.sha256 = normalizedScanned.sha256.trimmingCharacters(in: .whitespacesAndNewlines)

                if var existing = try FileRecord
                    .filter(FileRecord.Columns.sourcePath == sourceRoot)
                    .filter(FileRecord.Columns.relativePath == normalizedScanned.relativePath)
                    .fetchOne(db) {
                    existing.scanToken = scanToken

                    if normalizedScanned.sha256.isEmpty {
                        if Self.hasLikelyMetadataChanged(existing: existing, comparedTo: normalizedScanned) {
                            existing.fileSize = normalizedScanned.fileSize
                            existing.modifiedAt = normalizedScanned.modifiedAt
                            // Hash becomes unknown until lazy hashing resolves it near upload.
                            existing.sha256 = ""
                            existing.glacierKey = ""
                            existing.uploadedAt = nil
                            existing.remoteVerifiedAt = nil
                            existing.storageClass = FileRecord.deepArchiveStorageClass
                            try existing.update(db)
                            pendingRecords.append(existing)
                        } else {
                            try existing.update(db)
                            let hasMissingStoredHash = existing.sha256
                                .trimmingCharacters(in: .whitespacesAndNewlines)
                                .isEmpty
                            if existing.uploadedAt == nil || hasMissingStoredHash {
                                pendingRecords.append(existing)
                            }
                        }
                    } else {
                        if Self.hasContentChanged(existing: existing, comparedTo: normalizedScanned) {
                            existing.fileSize = normalizedScanned.fileSize
                            existing.modifiedAt = normalizedScanned.modifiedAt
                            existing.sha256 = normalizedScanned.sha256
                            existing.glacierKey = ""
                            existing.uploadedAt = nil
                            existing.remoteVerifiedAt = nil
                            existing.storageClass = FileRecord.deepArchiveStorageClass
                            try existing.update(db)
                            pendingRecords.append(existing)
                        } else {
                            // Keep metadata in sync even when hash confirms the object is unchanged.
                            existing.fileSize = normalizedScanned.fileSize
                            existing.modifiedAt = normalizedScanned.modifiedAt
                            try existing.update(db)
                            if existing.uploadedAt == nil {
                                pendingRecords.append(existing)
                            }
                        }
                    }

                    continue
                }

                var newRecord = normalizedScanned
                newRecord.sourcePath = sourceRoot
                newRecord.glacierKey = ""
                newRecord.uploadedAt = nil
                newRecord.storageClass = FileRecord.deepArchiveStorageClass
                newRecord.scanToken = scanToken
                try newRecord.insert(db)
                pendingRecords.append(newRecord)
            }

            return pendingRecords
        }
    }

    func finishScan(for sourceRoot: String, scanToken: String) throws {
        try dbQueue.write { db in
            try db.execute(
                sql: """
                DELETE FROM \(FileRecord.databaseTableName)
                WHERE sourcePath = ?
                  AND (scanToken IS NULL OR scanToken != ?)
                """,
                arguments: [sourceRoot, scanToken]
            )
        }
    }

    /// Marks a file uploaded. With `bucket`, also records that the file's source now owns its folder in that
    /// bucket, so later runs stop checking whether someone else's objects are there.
    func markUploaded(id: Int64, glacierKey: String, bucket: String? = nil) throws {
        try markUploaded(records: [(id: id, glacierKey: glacierKey)], bucket: bucket)
    }

    func markUploaded(records: [(id: Int64, glacierKey: String)], bucket: String? = nil) throws {
        guard !records.isEmpty else {
            return
        }

        try dbQueue.write { db in
            let uploadedAt = Date()
            for record in records {
                try db.execute(
                    sql: """
                    UPDATE \(FileRecord.databaseTableName)
                    SET uploadedAt = ?, glacierKey = ?, storageClass = ?, remoteVerifiedAt = NULL
                    WHERE id = ?
                    """,
                    arguments: [uploadedAt, record.glacierKey, FileRecord.deepArchiveStorageClass, record.id]
                )
                if let bucket {
                    try db.execute(
                        sql: """
                        UPDATE \(Self.sourceKeyPrefixBucketTableName)
                        SET confirmedAt = ?
                        WHERE bucket = ? AND confirmedAt IS NULL
                          AND sourcePath = (SELECT sourcePath FROM \(FileRecord.databaseTableName) WHERE id = ?)
                        """,
                        arguments: [uploadedAt, bucket, record.id]
                    )
                }
            }
        }
    }

    /// Records that the remote audit confirmed these objects, so they aren't checked again for a while.
    func markRemoteVerified(ids: [Int64], bucket: String? = nil, at date: Date = Date()) throws {
        guard !ids.isEmpty else {
            return
        }

        try dbQueue.write { db in
            for id in ids {
                try db.execute(
                    sql: "UPDATE \(FileRecord.databaseTableName) SET remoteVerifiedAt = ?, remoteVerifiedBucket = ? WHERE id = ?",
                    arguments: [date, bucket, id]
                )
            }
        }
    }

    func markPending(id: Int64) throws {
        try dbQueue.write { db in
            try db.execute(
                sql: """
                UPDATE \(FileRecord.databaseTableName)
                SET uploadedAt = NULL, storageClass = ?, remoteVerifiedAt = NULL
                WHERE id = ?
                """,
                arguments: [FileRecord.deepArchiveStorageClass, id]
            )
        }
    }

    func fileCount() throws -> Int {
        try dbQueue.read { db in
            try Int.fetchOne(db, sql: "SELECT COUNT(*) FROM \(FileRecord.databaseTableName)") ?? 0
        }
    }

    func uploadedCount() throws -> Int {
        try dbQueue.read { db in
            try Int.fetchOne(
                db,
                sql: "SELECT COUNT(*) FROM \(FileRecord.databaseTableName) WHERE uploadedAt IS NOT NULL"
            ) ?? 0
        }
    }

    func uploadedCount(for sourceRoot: String) throws -> Int {
        try dbQueue.read { db in
            try Int.fetchOne(
                db,
                sql: """
                SELECT COUNT(*)
                FROM \(FileRecord.databaseTableName)
                WHERE sourcePath = ? AND uploadedAt IS NOT NULL
                """,
                arguments: [sourceRoot]
            ) ?? 0
        }
    }

    // MARK: - Per-source key prefixes

    /// The bucket prefix assigned to a source folder, or nil if it hasn't been backed up since prefixes existed.
    /// An empty string means the source uses the original layout at the top level of the bucket.
    func sourceKeyPrefix(for sourceRoot: String) throws -> String? {
        try dbQueue.read { db in
            try String.fetchOne(
                db,
                sql: "SELECT keyPrefix FROM \(Self.sourceKeyPrefixTableName) WHERE sourcePath = ?",
                arguments: [sourceRoot]
            )
        }
    }

    /// Returns the bucket prefix for a source folder, choosing and storing one the first time it is asked.
    ///
    /// A source that already has files uploaded under the original layout keeps the empty prefix, so its
    /// existing objects stay where they are. Otherwise the prefix is `<computer>/<folder>`, with `-2`, `-3`, ...
    /// added to the folder name if that would overlap a prefix or uploaded key that is already in use.
    func assignSourceKeyPrefix(
        for sourceRoot: String,
        bucket: String,
        layout: SourceKeyPrefix.NewSourceLayout,
        computerName: String,
        rejecting rejectedPrefixes: Set<String> = []
    ) throws -> String {
        try dbQueue.write { db in
            if let existing = try String.fetchOne(
                db,
                sql: "SELECT keyPrefix FROM \(Self.sourceKeyPrefixTableName) WHERE sourcePath = ?",
                arguments: [sourceRoot]
            ) {
                try Self.recordSourceBucket(sourceRoot: sourceRoot, bucket: bucket, db: db)
                return existing
            }

            let prefix = try Self.proposedSourceKeyPrefix(
                for: sourceRoot,
                layout: layout,
                computerName: computerName,
                rejecting: rejectedPrefixes,
                db: db
            )

            try db.execute(
                sql: """
                INSERT INTO \(Self.sourceKeyPrefixTableName) (sourcePath, keyPrefix, assignedAt)
                VALUES (?, ?, ?)
                """,
                arguments: [sourceRoot, prefix, Date()]
            )
            try Self.recordSourceBucket(sourceRoot: sourceRoot, bucket: bucket, db: db)
            return prefix
        }
    }

    /// The prefix `assignSourceKeyPrefix` would choose, without storing it. Lets the caller check the bucket
    /// for objects already under a candidate and pass the taken ones back as `rejecting`.
    func proposeSourceKeyPrefix(
        for sourceRoot: String,
        layout: SourceKeyPrefix.NewSourceLayout,
        computerName: String,
        rejecting rejectedPrefixes: Set<String> = []
    ) throws -> String {
        try dbQueue.read { db in
            try Self.proposedSourceKeyPrefix(
                for: sourceRoot,
                layout: layout,
                computerName: computerName,
                rejecting: rejectedPrefixes,
                db: db
            )
        }
    }

    private static func proposedSourceKeyPrefix(
        for sourceRoot: String,
        layout: SourceKeyPrefix.NewSourceLayout,
        computerName: String,
        rejecting rejectedPrefixes: Set<String>,
        db: Database
    ) throws -> String {
        // Uploaded files, or a multipart upload in progress (resumed by key), mean the source already has
        // objects at the top level of the bucket.
        let hasLegacyUploads = try Bool.fetchOne(
            db,
            sql: """
            SELECT EXISTS(
                SELECT 1 FROM \(FileRecord.databaseTableName)
                WHERE sourcePath = ? AND (uploadedAt IS NOT NULL OR glacierKey != '')
            ) OR EXISTS(
                SELECT 1 FROM \(MultipartUploadRecord.databaseTableName) AS upload
                JOIN \(FileRecord.databaseTableName) AS file ON file.id = upload.fileRecordId
                WHERE file.sourcePath = ?
            )
            """,
            arguments: [sourceRoot, sourceRoot]
        ) ?? false

        if hasLegacyUploads || layout == .bucketRoot {
            return ""
        }

        var attempt = 1
        var candidate = SourceKeyPrefix.candidate(sourceRoot: sourceRoot, computerName: computerName, attempt: attempt)
        while try rejectedPrefixes.contains(candidate)
            || isKeyPrefixInUse(candidate, excludingSource: sourceRoot, db: db) {
            attempt += 1
            candidate = SourceKeyPrefix.candidate(sourceRoot: sourceRoot, computerName: computerName, attempt: attempt)
        }
        return candidate
    }

    /// True if `sourceRoot` has backed up to `bucket` before.
    func hasSourceUsedBucket(_ sourceRoot: String, bucket: String) throws -> Bool {
        try dbQueue.read { db in
            try Bool.fetchOne(
                db,
                sql: "SELECT EXISTS(SELECT 1 FROM \(Self.sourceKeyPrefixBucketTableName) WHERE sourcePath = ? AND bucket = ?)",
                arguments: [sourceRoot, bucket]
            ) ?? false
        }
    }

    /// True once `sourceRoot` has uploaded at least one file into its folder in `bucket`. Until then the folder
    /// is only reserved locally, so each run checks the bucket again before using it.
    func hasSourceUploadedToBucket(_ sourceRoot: String, bucket: String) throws -> Bool {
        try dbQueue.read { db in
            try Bool.fetchOne(
                db,
                sql: """
                SELECT EXISTS(
                    SELECT 1 FROM \(Self.sourceKeyPrefixBucketTableName)
                    WHERE sourcePath = ? AND bucket = ? AND confirmedAt IS NOT NULL
                )
                """,
                arguments: [sourceRoot, bucket]
            ) ?? false
        }
    }

    /// Remembers every bucket a source has backed up to, since its objects stay in each one.
    private static func recordSourceBucket(sourceRoot: String, bucket: String, db: Database) throws {
        try db.execute(
            sql: "INSERT OR IGNORE INTO \(sourceKeyPrefixBucketTableName) (sourcePath, bucket) VALUES (?, ?)",
            arguments: [sourceRoot, bucket]
        )
    }

    /// The non-empty prefixes of every source except `sourceRoot` that has ever backed up to `bucket`.
    func otherSourceKeyPrefixes(excluding sourceRoot: String, bucket: String) throws -> [String] {
        try dbQueue.read { db in
            try String.fetchAll(
                db,
                sql: """
                SELECT DISTINCT prefix.keyPrefix
                FROM \(Self.sourceKeyPrefixTableName) AS prefix
                JOIN \(Self.sourceKeyPrefixBucketTableName) AS used ON used.sourcePath = prefix.sourcePath
                WHERE prefix.sourcePath != ? AND prefix.keyPrefix != '' AND used.bucket = ?
                """,
                arguments: [sourceRoot, bucket]
            )
        }
    }

    private static let sourceKeyPrefixTableName = "sourceKeyPrefixes"
    private static let sourceKeyPrefixBucketTableName = "sourceKeyPrefixBuckets"

    /// True if `candidate` equals or nests with another source's prefix, or if any uploaded key of another
    /// source already lives under `candidate/`.
    private static func isKeyPrefixInUse(_ candidate: String, excludingSource sourceRoot: String, db: Database) throws -> Bool {
        let folderStart = candidate + "/"
        // "0" sorts right after "/", so [candidate/, candidate0) is every key that starts with "candidate/".
        let folderEnd = candidate + "0"
        let prefixClash = try Bool.fetchOne(
            db,
            sql: """
            SELECT EXISTS(
                SELECT 1 FROM \(sourceKeyPrefixTableName)
                WHERE sourcePath != ? AND keyPrefix != ''
                  AND (keyPrefix = ? OR (keyPrefix >= ? AND keyPrefix < ?) OR (? >= keyPrefix || '/' AND ? < keyPrefix || '0'))
            )
            """,
            arguments: [sourceRoot, candidate, folderStart, folderEnd, candidate, candidate]
        ) ?? false
        if prefixClash {
            return true
        }
        return try Bool.fetchOne(
            db,
            sql: """
            SELECT EXISTS(
                SELECT 1 FROM \(FileRecord.databaseTableName)
                WHERE sourcePath != ? AND glacierKey != ''
                  AND (glacierKey = ? OR (glacierKey >= ? AND glacierKey < ?))
            )
            """,
            arguments: [sourceRoot, candidate, folderStart, folderEnd]
        ) ?? false
    }

    private static func defaultDatabaseURL() throws -> URL {
        let fileManager = FileManager.default
        let appSupportURL = try fileManager.url(
            for: .applicationSupportDirectory,
            in: .userDomainMask,
            appropriateFor: nil,
            create: true
        )
        let directory = appSupportURL.appendingPathComponent("IceVault", isDirectory: true)
        try fileManager.createDirectory(at: directory, withIntermediateDirectories: true)
        return directory.appendingPathComponent("icevault.sqlite")
    }

    private static func makeMigrator() -> DatabaseMigrator {
        var migrator = DatabaseMigrator()

        migrator.registerMigration("createFileRecords") { db in
            try db.create(table: FileRecord.databaseTableName) { table in
                table.autoIncrementedPrimaryKey("id")
                table.column("sourcePath", .text).notNull()
                table.column("relativePath", .text).notNull()
                table.column("fileSize", .integer).notNull()
                table.column("modifiedAt", .datetime).notNull()
                table.column("sha256", .text).notNull()
                table.column("glacierKey", .text).notNull().defaults(to: "")
                table.column("uploadedAt", .datetime)
                table.column("storageClass", .text).notNull().defaults(to: FileRecord.deepArchiveStorageClass)
            }

            try db.create(
                index: "idx_file_records_source_relative",
                on: FileRecord.databaseTableName,
                columns: ["sourcePath", "relativePath"],
                unique: true
            )

            try db.create(
                index: "idx_file_records_uploaded_at",
                on: FileRecord.databaseTableName,
                columns: ["uploadedAt"]
            )
        }

        migrator.registerMigration("createMultipartUploadRecords") { db in
            try db.create(table: MultipartUploadRecord.databaseTableName) { table in
                table.autoIncrementedPrimaryKey("id")
                table.column("fileRecordId", .integer)
                    .notNull()
                    .references(FileRecord.databaseTableName, onDelete: .cascade)
                table.column("bucket", .text).notNull()
                table.column("key", .text).notNull()
                table.column("uploadId", .text).notNull()
                table.column("totalParts", .integer).notNull()
                table.column("completedPartsJSON", .text).notNull().defaults(to: "[]")
                table.column("createdAt", .datetime).notNull()
                table.column("lastUpdatedAt", .datetime).notNull()
            }

            try db.create(
                index: "idx_multipart_upload_bucket_key",
                on: MultipartUploadRecord.databaseTableName,
                columns: ["bucket", "key"],
                unique: true
            )

            try db.create(
                index: "idx_multipart_upload_upload_id",
                on: MultipartUploadRecord.databaseTableName,
                columns: ["uploadId"],
                unique: true
            )

            try db.create(
                index: "idx_multipart_upload_last_updated_at",
                on: MultipartUploadRecord.databaseTableName,
                columns: ["lastUpdatedAt"]
            )
        }

        migrator.registerMigration("addMultipartUploadResumeToken") { db in
            try db.alter(table: MultipartUploadRecord.databaseTableName) { table in
                table.add(column: "resumeToken", .text).notNull().defaults(to: "")
            }
        }

        migrator.registerMigration("addFileRecordScanToken") { db in
            try db.alter(table: FileRecord.databaseTableName) { table in
                table.add(column: "scanToken", .text)
            }

            try db.create(
                index: "idx_file_records_source_scan_token_uploaded_at",
                on: FileRecord.databaseTableName,
                columns: ["sourcePath", "scanToken", "uploadedAt"]
            )
        }

        migrator.registerMigration("addFileRecordRemoteVerifiedAt") { db in
            try db.alter(table: FileRecord.databaseTableName) { table in
                table.add(column: "remoteVerifiedAt", .datetime)
            }
        }

        migrator.registerMigration("addFileRecordRemoteVerifiedBucket") { db in
            try db.alter(table: FileRecord.databaseTableName) { table in
                table.add(column: "remoteVerifiedBucket", .text)
            }
        }

        migrator.registerMigration("createSourceKeyPrefixes") { db in
            try db.create(table: DatabaseService.sourceKeyPrefixTableName) { table in
                table.primaryKey("sourcePath", .text)
                table.column("keyPrefix", .text).notNull()
                table.column("assignedAt", .datetime).notNull()
            }
            try db.create(table: DatabaseService.sourceKeyPrefixBucketTableName) { table in
                table.column("sourcePath", .text).notNull()
                    .references(DatabaseService.sourceKeyPrefixTableName, column: "sourcePath", onDelete: .cascade)
                table.column("bucket", .text).notNull()
                table.primaryKey(["sourcePath", "bucket"])
            }
        }

        migrator.registerMigration("addSourceKeyPrefixBucketConfirmedAt") { db in
            try db.alter(table: DatabaseService.sourceKeyPrefixBucketTableName) { table in
                table.add(column: "confirmedAt", .datetime)
            }
            // Sources that already uploaded files own their folder in the bucket they used.
            try db.execute(
                sql: """
                UPDATE \(DatabaseService.sourceKeyPrefixBucketTableName)
                SET confirmedAt = ?
                WHERE EXISTS(
                    SELECT 1 FROM \(FileRecord.databaseTableName) AS file
                    WHERE file.sourcePath = \(DatabaseService.sourceKeyPrefixBucketTableName).sourcePath
                      AND file.uploadedAt IS NOT NULL
                )
                """,
                arguments: [Date()]
            )
        }

        return migrator
    }

    private static func hasContentChanged(existing: FileRecord, comparedTo scanned: FileRecord) -> Bool {
        if existing.fileSize != scanned.fileSize {
            return true
        }

        if existing.sha256.isEmpty || scanned.sha256.isEmpty {
            return true
        }

        if existing.sha256 != scanned.sha256 {
            return true
        }

        return false
    }

    private static func hasLikelyMetadataChanged(existing: FileRecord, comparedTo scanned: FileRecord) -> Bool {
        if existing.fileSize != scanned.fileSize {
            return true
        }

        let modifiedAtDelta = abs(existing.modifiedAt.timeIntervalSince(scanned.modifiedAt))
        if modifiedAtDelta > metadataTimestampTolerance {
            return true
        }

        return false
    }
}
