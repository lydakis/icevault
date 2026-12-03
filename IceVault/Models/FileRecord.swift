import Foundation
import GRDB

struct FileRecord: Codable, FetchableRecord, MutablePersistableRecord, Identifiable {
    static let databaseTableName = "file_records"
    static let deepArchiveStorageClass = "DEEP_ARCHIVE"

    var id: Int64?
    var sourcePath: String
    var relativePath: String
    var fileSize: Int64
    var modifiedAt: Date
    var sha256: String
    var glacierKey: String
    var uploadedAt: Date?
    var storageClass: String
    var scanToken: String?
    /// When the remote audit last confirmed the S3 object matches. Reset whenever the file is re-uploaded.
    var remoteVerifiedAt: Date?
    /// The bucket that remote audit checked, so switching buckets forces a fresh check.
    var remoteVerifiedBucket: String?

    init(
        id: Int64? = nil,
        sourcePath: String,
        relativePath: String,
        fileSize: Int64,
        modifiedAt: Date,
        sha256: String = "",
        glacierKey: String = "",
        uploadedAt: Date? = nil,
        storageClass: String = FileRecord.deepArchiveStorageClass,
        scanToken: String? = nil,
        remoteVerifiedAt: Date? = nil,
        remoteVerifiedBucket: String? = nil
    ) {
        self.id = id
        self.sourcePath = sourcePath
        self.relativePath = relativePath
        self.fileSize = fileSize
        self.modifiedAt = modifiedAt
        self.sha256 = sha256
        self.glacierKey = glacierKey
        self.uploadedAt = uploadedAt
        self.storageClass = storageClass
        self.scanToken = scanToken
        self.remoteVerifiedAt = remoteVerifiedAt
        self.remoteVerifiedBucket = remoteVerifiedBucket
    }

    mutating func didInsert(_ inserted: InsertionSuccess) {
        id = inserted.rowID
    }

    enum Columns: String, ColumnExpression {
        case id
        case sourcePath
        case relativePath
        case fileSize
        case modifiedAt
        case sha256
        case glacierKey
        case uploadedAt
        case storageClass
        case scanToken
        case remoteVerifiedAt
        case remoteVerifiedBucket
    }
}
