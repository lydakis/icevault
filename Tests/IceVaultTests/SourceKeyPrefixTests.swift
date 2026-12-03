import AWSS3
import Foundation
import XCTest
@testable import IceVault

final class SourceKeyPrefixTests: XCTestCase {
    // MARK: - Naming

    func testSanitizedComponentKeepsLettersDigitsAndReplacesEverythingElse() {
        XCTAssertEqual(SourceKeyPrefix.sanitizedComponent("Sam's MacBook Pro", fallback: "Mac"), "Sam-s-MacBook-Pro")
        XCTAssertEqual(SourceKeyPrefix.sanitizedComponent("Φωτογραφίες 2025", fallback: "Source"), "Φωτογραφίες-2025")
        XCTAssertEqual(SourceKeyPrefix.sanitizedComponent("a/b\\c", fallback: "Source"), "a-b-c")
        XCTAssertEqual(SourceKeyPrefix.sanitizedComponent("  --  ", fallback: "Source"), "Source")
        XCTAssertEqual(SourceKeyPrefix.sanitizedComponent("..", fallback: "Source"), "Source")
        XCTAssertEqual(SourceKeyPrefix.sanitizedComponent("file_name.v2", fallback: "Source"), "file_name.v2")
    }

    func testCandidateUsesComputerAndFolderNames() {
        XCTAssertEqual(
            SourceKeyPrefix.candidate(sourceRoot: "/Users/sam/Documents", computerName: "Sam's Mac", attempt: 1),
            "Sam-s-Mac/Documents"
        )
        XCTAssertEqual(
            SourceKeyPrefix.candidate(sourceRoot: "/Users/sam/Documents/", computerName: "Sam's Mac", attempt: 3),
            "Sam-s-Mac/Documents-3"
        )
        XCTAssertEqual(
            SourceKeyPrefix.candidate(sourceRoot: "/", computerName: "", attempt: 1),
            "Mac/Source"
        )
    }

    func testObjectKeyJoinsPrefixAndRelativePath() {
        XCTAssertEqual(SourceKeyPrefix.objectKey(prefix: "", relativePath: "/a/b.txt"), "a/b.txt")
        XCTAssertEqual(SourceKeyPrefix.objectKey(prefix: "Mac/Docs", relativePath: "a/b.txt"), "Mac/Docs/a/b.txt")
        XCTAssertEqual(SourceKeyPrefix.objectKey(prefix: "Mac/Docs/", relativePath: "a\\b.txt"), "Mac/Docs/a/b.txt")
    }

    // MARK: - Assignment

    func testNewSourceGetsComputerAndFolderPrefixThatStaysStable() throws {
        let database = try makeDatabaseService()

        let first = try database.assignSourceKeyPrefix(
            for: "/Users/sam/Documents",
            bucket: "bucket",
            layout: .perSourceFolder,
            computerName: "Sam's Mac"
        )
        XCTAssertEqual(first, "Sam-s-Mac/Documents")

        // A renamed Mac keeps the prefix it already had.
        let second = try database.assignSourceKeyPrefix(
            for: "/Users/sam/Documents",
            bucket: "bucket",
            layout: .perSourceFolder,
            computerName: "Renamed Mac"
        )
        XCTAssertEqual(second, "Sam-s-Mac/Documents")
        XCTAssertEqual(try database.sourceKeyPrefix(for: "/Users/sam/Documents"), "Sam-s-Mac/Documents")
    }

    func testSourcesWithSameFolderNameGetDistinctPrefixes() throws {
        let database = try makeDatabaseService()

        let internalDrive = try database.assignSourceKeyPrefix(
            for: "/Users/sam/Photos",
            bucket: "bucket",
            layout: .perSourceFolder,
            computerName: "Mac"
        )
        let external = try database.assignSourceKeyPrefix(
            for: "/Volumes/Backup/Photos",
            bucket: "bucket",
            layout: .perSourceFolder,
            computerName: "Mac"
        )
        let third = try database.assignSourceKeyPrefix(
            for: "/Volumes/Other/Photos",
            bucket: "bucket",
            layout: .perSourceFolder,
            computerName: "Mac"
        )

        XCTAssertEqual(internalDrive, "Mac/Photos")
        XCTAssertEqual(external, "Mac/Photos-2")
        XCTAssertEqual(third, "Mac/Photos-3")
    }

    func testSourceWithUploadsFromBeforePrefixesKeepsBucketRootLayout() throws {
        let database = try makeDatabaseService()
        var legacy = FileRecord(
            sourcePath: "/Users/sam",
            relativePath: "Documents/taxes.pdf",
            fileSize: 3,
            modifiedAt: Date(timeIntervalSince1970: 1_700_000_000),
            sha256: "abc",
            glacierKey: "Documents/taxes.pdf",
            uploadedAt: Date(),
            storageClass: FileRecord.deepArchiveStorageClass
        )
        try database.insertFile(&legacy)

        let prefix = try database.assignSourceKeyPrefix(
            for: "/Users/sam",
            bucket: "bucket",
            layout: .perSourceFolder,
            computerName: "Mac"
        )

        XCTAssertEqual(prefix, "")
    }

    func testNewPrefixAvoidsKeysAlreadyUploadedAtBucketRoot() throws {
        let database = try makeDatabaseService()
        // An older source that was backed up at the top level happens to contain a folder "Mac/Documents".
        var legacy = FileRecord(
            sourcePath: "/Users/sam",
            relativePath: "Mac/Documents/notes.txt",
            fileSize: 3,
            modifiedAt: Date(timeIntervalSince1970: 1_700_000_000),
            sha256: "abc",
            glacierKey: "Mac/Documents/notes.txt",
            uploadedAt: Date(),
            storageClass: FileRecord.deepArchiveStorageClass
        )
        try database.insertFile(&legacy)

        let prefix = try database.assignSourceKeyPrefix(
            for: "/Volumes/External/Documents",
            bucket: "bucket",
            layout: .perSourceFolder,
            computerName: "Mac"
        )

        XCTAssertEqual(prefix, "Mac/Documents-2")
    }

    func testSourceWithMultipartUploadInProgressKeepsBucketRootLayout() throws {
        let database = try makeDatabaseService()
        var pending = FileRecord(
            sourcePath: "/Users/sam",
            relativePath: "big.mov",
            fileSize: 100,
            modifiedAt: Date(timeIntervalSince1970: 1_700_000_000),
            sha256: "abc",
            glacierKey: "",
            uploadedAt: nil,
            storageClass: FileRecord.deepArchiveStorageClass
        )
        try database.insertFile(&pending)
        var upload = MultipartUploadRecord(
            fileRecordId: try XCTUnwrap(pending.id),
            bucket: "bucket",
            key: "big.mov",
            uploadId: "upload-1",
            totalParts: 4
        )
        try database.insertMultipartUpload(&upload)

        let prefix = try database.assignSourceKeyPrefix(
            for: "/Users/sam",
            bucket: "bucket",
            layout: .perSourceFolder,
            computerName: "Mac"
        )

        XCTAssertEqual(prefix, "", "Resuming the upload needs the key it was started with")
    }

    func testOtherSourcePrefixesOnlyIncludeTheSameBucket() throws {
        let database = try makeDatabaseService()
        _ = try database.assignSourceKeyPrefix(for: "/a/Docs", bucket: "bucket-a", layout: .perSourceFolder, computerName: "Mac")
        _ = try database.assignSourceKeyPrefix(for: "/b/Photos", bucket: "bucket-b", layout: .perSourceFolder, computerName: "Mac")

        XCTAssertEqual(try database.otherSourceKeyPrefixes(excluding: "/legacy", bucket: "bucket-a"), ["Mac/Docs"])
        XCTAssertEqual(try database.otherSourceKeyPrefixes(excluding: "/legacy", bucket: "bucket-b"), ["Mac/Photos"])

        // A source that moves to another bucket is tracked there too, and still owns its folder in the old one,
        // where its objects remain.
        _ = try database.assignSourceKeyPrefix(for: "/a/Docs", bucket: "bucket-b", layout: .perSourceFolder, computerName: "Mac")
        XCTAssertEqual(try database.otherSourceKeyPrefixes(excluding: "/legacy", bucket: "bucket-a"), ["Mac/Docs"])
        XCTAssertEqual(
            Set(try database.otherSourceKeyPrefixes(excluding: "/legacy", bucket: "bucket-b")),
            ["Mac/Docs", "Mac/Photos"]
        )
    }

    func testBucketRootLayoutAssignsEmptyPrefix() throws {
        let database = try makeDatabaseService()

        let prefix = try database.assignSourceKeyPrefix(
            for: "/Users/sam/Documents",
            bucket: "bucket",
            layout: .bucketRoot,
            computerName: "Mac"
        )

        XCTAssertEqual(prefix, "")
    }

    // MARK: - Backups

    func testBackupUploadsNewSourceUnderItsPrefix() async throws {
        let parent = try makeTempDirectory()
        defer { try? FileManager.default.removeItem(at: parent) }
        let sourceRoot = parent.appendingPathComponent("My Documents", isDirectory: true)
        let fileURL = sourceRoot.appendingPathComponent("nested/file.txt")
        try FileManager.default.createDirectory(at: fileURL.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data("hello".utf8).write(to: fileURL)

        let database = try makeDatabaseService()
        let mockS3 = MockBackupEngineS3Client()

        try await runBackup(sourceRoot: sourceRoot, database: database, s3: mockS3)

        XCTAssertEqual(mockS3.putObjectInputs.compactMap(\.key), ["Test-Mac/My-Documents/nested/file.txt"])
        XCTAssertEqual(try database.allFiles().first?.glacierKey, "Test-Mac/My-Documents/nested/file.txt")
    }

    func testBackupsOfTwoSourcesWithSameFolderNameDoNotOverwriteEachOther() async throws {
        let parent = try makeTempDirectory()
        defer { try? FileManager.default.removeItem(at: parent) }
        let firstSource = parent.appendingPathComponent("a/Photos", isDirectory: true)
        let secondSource = parent.appendingPathComponent("b/Photos", isDirectory: true)
        for source in [firstSource, secondSource] {
            try FileManager.default.createDirectory(at: source, withIntermediateDirectories: true)
            try Data(source.path.utf8).write(to: source.appendingPathComponent("same-name.jpg"))
        }

        let database = try makeDatabaseService()
        let mockS3 = MockBackupEngineS3Client()

        try await runBackup(sourceRoot: firstSource, database: database, s3: mockS3)
        try await runBackup(sourceRoot: secondSource, database: database, s3: mockS3)

        XCTAssertEqual(
            mockS3.putObjectInputs.compactMap(\.key),
            ["Test-Mac/Photos/same-name.jpg", "Test-Mac/Photos-2/same-name.jpg"]
        )
    }

    func testNewFilesInSourceBackedUpBeforePrefixesStayAtBucketRoot() async throws {
        let sourceRoot = try makeTempDirectory()
        defer { try? FileManager.default.removeItem(at: sourceRoot) }
        try Data("unchanged".utf8).write(to: sourceRoot.appendingPathComponent("old.txt"))
        try Data("brand new".utf8).write(to: sourceRoot.appendingPathComponent("new.txt"))

        let database = try makeDatabaseService()
        // The source was uploaded by an older IceVault, which stored keys relative to the bucket root.
        var legacy = FileRecord(
            sourcePath: sourceRoot.path,
            relativePath: "gone.txt",
            fileSize: 1,
            modifiedAt: Date(timeIntervalSince1970: 1_700_000_000),
            sha256: "abc",
            glacierKey: "gone.txt",
            uploadedAt: Date(),
            storageClass: FileRecord.deepArchiveStorageClass
        )
        try database.insertFile(&legacy)

        let mockS3 = MockBackupEngineS3Client()
        try await runBackup(sourceRoot: sourceRoot, database: database, s3: mockS3)

        XCTAssertEqual(Set(mockS3.putObjectInputs.compactMap(\.key)), ["old.txt", "new.txt"])
        XCTAssertEqual(try database.sourceKeyPrefix(for: sourceRoot.path), "")
    }

    func testTopLevelSourceDoesNotUploadIntoAnotherSourcesFolder() async throws {
        let sourceRoot = try makeTempDirectory()
        defer { try? FileManager.default.removeItem(at: sourceRoot) }
        try Data("keep".utf8).write(to: sourceRoot.appendingPathComponent("keep.txt"))
        let conflicting = sourceRoot.appendingPathComponent("Test-Mac/Docs/notes.txt")
        try FileManager.default.createDirectory(at: conflicting.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data("notes".utf8).write(to: conflicting)

        let database = try makeDatabaseService()
        // This source was backed up at the top level by an older IceVault...
        var legacy = FileRecord(
            sourcePath: sourceRoot.path,
            relativePath: "gone.txt",
            fileSize: 1,
            modifiedAt: Date(timeIntervalSince1970: 1_700_000_000),
            sha256: "abc",
            glacierKey: "gone.txt",
            uploadedAt: Date(),
            storageClass: FileRecord.deepArchiveStorageClass
        )
        try database.insertFile(&legacy)
        XCTAssertEqual(
            try database.assignSourceKeyPrefix(for: sourceRoot.path, bucket: "bucket", layout: .perSourceFolder, computerName: "Test Mac"),
            ""
        )
        // ...and another folder now owns Test-Mac/Docs.
        XCTAssertEqual(
            try database.assignSourceKeyPrefix(for: "/Volumes/External/Docs", bucket: "bucket", layout: .perSourceFolder, computerName: "Test Mac"),
            "Test-Mac/Docs"
        )

        let mockS3 = MockBackupEngineS3Client()
        let job = try await runBackup(sourceRoot: sourceRoot, database: database, s3: mockS3)

        XCTAssertEqual(mockS3.putObjectInputs.compactMap(\.key), ["keep.txt"])
        let warnings = await MainActor.run { job.warnings }
        XCTAssertTrue(
            warnings.contains { $0.contains("Test-Mac/Docs/notes.txt") && $0.contains("another backed-up folder") },
            "\(warnings)"
        )
        XCTAssertEqual(try database.pendingFiles(for: sourceRoot.path).map(\.relativePath), ["Test-Mac/Docs/notes.txt"])
    }

    func testNewSourceSkipsFolderNameThatAlreadyHasObjectsInTheBucket() async throws {
        let parent = try makeTempDirectory()
        defer { try? FileManager.default.removeItem(at: parent) }
        let sourceRoot = parent.appendingPathComponent("Documents", isDirectory: true)
        try FileManager.default.createDirectory(at: sourceRoot, withIntermediateDirectories: true)
        try Data("report".utf8).write(to: sourceRoot.appendingPathComponent("report.pdf"))

        let database = try makeDatabaseService()
        let mockS3 = MockBackupEngineS3Client()
        // Another Mac sharing the bucket already stored files under Test-Mac/Documents/.
        let s3 = PrefixOccupiedS3Client(inner: mockS3, occupiedPrefixes: ["Test-Mac/Documents/"])

        try await runBackup(sourceRoot: sourceRoot, database: database, s3: s3)

        XCTAssertEqual(mockS3.putObjectInputs.compactMap(\.key), ["Test-Mac/Documents-2/report.pdf"])
        XCTAssertEqual(s3.listedPrefixes, ["Test-Mac/Documents/", "Test-Mac/Documents-2/"])

        // Later runs reuse the stored folder without asking the bucket again.
        try Data("v2".utf8).write(to: sourceRoot.appendingPathComponent("report.pdf"))
        try await runBackup(sourceRoot: sourceRoot, database: database, s3: s3)
        XCTAssertEqual(s3.listedPrefixes.count, 2)
    }

    func testExistingFolderIsNotReusedInANewBucketWhereItIsTaken() async throws {
        let parent = try makeTempDirectory()
        defer { try? FileManager.default.removeItem(at: parent) }
        let sourceRoot = parent.appendingPathComponent("Documents", isDirectory: true)
        try FileManager.default.createDirectory(at: sourceRoot, withIntermediateDirectories: true)
        try Data("report".utf8).write(to: sourceRoot.appendingPathComponent("report.pdf"))

        let database = try makeDatabaseService()
        // The source got Test-Mac/Documents in its first bucket.
        XCTAssertEqual(
            try database.assignSourceKeyPrefix(for: sourceRoot.path, bucket: "old-bucket", layout: .perSourceFolder, computerName: "Test Mac"),
            "Test-Mac/Documents"
        )
        let mockS3 = MockBackupEngineS3Client()
        // In the new bucket, another Mac already stores files under that folder.
        let s3 = PrefixOccupiedS3Client(inner: mockS3, occupiedPrefixes: ["Test-Mac/Documents/"])
        let backupEngine = BackupEngine(
            computerName: { "Test Mac" },
            database: database,
            glacierClientFactory: { _, _, _, _, db in GlacierClient(s3Client: s3, database: db) }
        )
        let settings = AppState.Settings(
            awsAccessKey: "access",
            awsSecretKey: "secret",
            awsRegion: "us-east-1",
            bucket: "bucket",
            sourcePath: sourceRoot.path
        )
        let job = await MainActor.run { BackupJob(sourceRoot: sourceRoot.path, bucket: "bucket") }

        do {
            try await backupEngine.run(job: job, settings: settings)
            XCTFail("Expected the backup to refuse a taken folder")
        } catch BackupEngineError.bucketFolderTaken(let prefix, let bucket) {
            XCTAssertEqual(prefix, "Test-Mac/Documents")
            XCTAssertEqual(bucket, "bucket")
        }
        XCTAssertTrue(mockS3.putObjectInputs.isEmpty)
        XCTAssertFalse(try database.hasSourceUsedBucket(sourceRoot.path, bucket: "bucket"))
    }

    func testFolderReservedByAFailedFirstRunIsCheckedAgainOnRetry() async throws {
        let parent = try makeTempDirectory()
        defer { try? FileManager.default.removeItem(at: parent) }
        let sourceRoot = parent.appendingPathComponent("Documents", isDirectory: true)
        try FileManager.default.createDirectory(at: sourceRoot, withIntermediateDirectories: true)
        try Data("report".utf8).write(to: sourceRoot.appendingPathComponent("report.pdf"))

        let database = try makeDatabaseService()
        // A first run reserved the folder in this bucket, then failed before uploading anything.
        XCTAssertEqual(
            try database.assignSourceKeyPrefix(for: sourceRoot.path, bucket: "bucket", layout: .perSourceFolder, computerName: "Test Mac"),
            "Test-Mac/Documents"
        )
        XCTAssertFalse(try database.hasSourceUploadedToBucket(sourceRoot.path, bucket: "bucket"))

        // Meanwhile another Mac stored files under that folder.
        let mockS3 = MockBackupEngineS3Client()
        let s3 = PrefixOccupiedS3Client(inner: mockS3, occupiedPrefixes: ["Test-Mac/Documents/"])

        do {
            try await runBackup(sourceRoot: sourceRoot, database: database, s3: s3)
            XCTFail("Expected the retry to refuse a folder another Mac now uses")
        } catch BackupEngineError.bucketFolderTaken(let prefix, let bucket) {
            XCTAssertEqual(prefix, "Test-Mac/Documents")
            XCTAssertEqual(bucket, "bucket")
        }
        XCTAssertTrue(mockS3.putObjectInputs.isEmpty)
    }

    func testFolderIsNotRecheckedOnceTheSourceHasUploadedIntoIt() async throws {
        let parent = try makeTempDirectory()
        defer { try? FileManager.default.removeItem(at: parent) }
        let sourceRoot = parent.appendingPathComponent("Documents", isDirectory: true)
        try FileManager.default.createDirectory(at: sourceRoot, withIntermediateDirectories: true)
        try Data("report".utf8).write(to: sourceRoot.appendingPathComponent("report.pdf"))

        let database = try makeDatabaseService()
        try await runBackup(sourceRoot: sourceRoot, database: database, s3: MockBackupEngineS3Client())
        XCTAssertTrue(try database.hasSourceUploadedToBucket(sourceRoot.path, bucket: "bucket"))

        // The folder now holds this source's own objects, which must not read as another Mac's.
        try Data("notes".utf8).write(to: sourceRoot.appendingPathComponent("notes.txt"))
        let mockS3 = MockBackupEngineS3Client()
        let s3 = PrefixOccupiedS3Client(inner: mockS3, occupiedPrefixes: ["Test-Mac/Documents/"])
        try await runBackup(sourceRoot: sourceRoot, database: database, s3: s3)

        XCTAssertTrue(mockS3.putObjectInputs.compactMap(\.key).contains("Test-Mac/Documents/notes.txt"))
    }

    func testTopLevelSourceAuditDoesNotReuploadIntoAnotherSourcesFolder() async throws {
        let sourceRoot = try makeTempDirectory()
        defer { try? FileManager.default.removeItem(at: sourceRoot) }
        let fileURL = sourceRoot.appendingPathComponent("Test-Mac/Docs/report.pdf")
        try FileManager.default.createDirectory(at: fileURL.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data("report".utf8).write(to: fileURL)
        let attributes = try FileManager.default.attributesOfItem(atPath: fileURL.path)

        let database = try makeDatabaseService()
        // In this bucket another folder owns Test-Mac/Docs...
        _ = try database.assignSourceKeyPrefix(for: "/Volumes/External/Docs", bucket: "bucket", layout: .perSourceFolder, computerName: "Test Mac")
        // ...while an older IceVault uploaded this file at the top level of another bucket.
        var legacy = FileRecord(
            sourcePath: sourceRoot.path,
            relativePath: "Test-Mac/Docs/report.pdf",
            fileSize: Int64(truncating: attributes[.size] as! NSNumber),
            modifiedAt: try XCTUnwrap(attributes[.modificationDate] as? Date),
            sha256: "abc",
            glacierKey: "Test-Mac/Docs/report.pdf",
            uploadedAt: Date(timeIntervalSince1970: 1_700_000_000),
            storageClass: FileRecord.deepArchiveStorageClass
        )
        try database.insertFile(&legacy)
        _ = try database.assignSourceKeyPrefix(for: sourceRoot.path, bucket: "old-bucket", layout: .perSourceFolder, computerName: "Test Mac")

        let mockS3 = MockBackupEngineS3Client()
        let job = try await runBackup(sourceRoot: sourceRoot, database: database, s3: mockS3)

        XCTAssertTrue(mockS3.putObjectInputs.isEmpty)
        XCTAssertFalse(mockS3.headObjectInputs.contains { $0.key == "Test-Mac/Docs/report.pdf" })
        let warnings = await MainActor.run { job.warnings }
        XCTAssertTrue(warnings.contains { $0.contains("another backed-up folder") }, "\(warnings)")
    }

    func testTopLevelPendingFileWithStoredKeyIsNotUploadedIntoAnotherSourcesFolder() async throws {
        let sourceRoot = try makeTempDirectory()
        defer { try? FileManager.default.removeItem(at: sourceRoot) }
        let fileURL = sourceRoot.appendingPathComponent("Test-Mac/Docs/report.pdf")
        try FileManager.default.createDirectory(at: fileURL.deletingLastPathComponent(), withIntermediateDirectories: true)
        try Data("report".utf8).write(to: fileURL)
        let attributes = try FileManager.default.attributesOfItem(atPath: fileURL.path)

        let database = try makeDatabaseService()
        // Another folder owns Test-Mac/Docs in this bucket.
        _ = try database.assignSourceKeyPrefix(for: "/Volumes/External/Docs", bucket: "bucket", layout: .perSourceFolder, computerName: "Test Mac")
        // A top-level file the audit marked pending, which keeps its earlier key.
        var pending = FileRecord(
            sourcePath: sourceRoot.path,
            relativePath: "Test-Mac/Docs/report.pdf",
            fileSize: Int64(truncating: attributes[.size] as! NSNumber),
            modifiedAt: try XCTUnwrap(attributes[.modificationDate] as? Date),
            sha256: "abc",
            glacierKey: "Test-Mac/Docs/report.pdf",
            uploadedAt: nil,
            storageClass: FileRecord.deepArchiveStorageClass
        )
        try database.insertFile(&pending)

        let mockS3 = MockBackupEngineS3Client()
        let job = try await runBackup(sourceRoot: sourceRoot, database: database, s3: mockS3)

        XCTAssertEqual(try database.sourceKeyPrefix(for: sourceRoot.path), "")
        XCTAssertTrue(mockS3.putObjectInputs.isEmpty)
        let warnings = await MainActor.run { job.warnings }
        XCTAssertTrue(warnings.contains { $0.contains("another backed-up folder") }, "\(warnings)")
    }

    // MARK: - Helpers

    @discardableResult
    private func runBackup(sourceRoot: URL, database: DatabaseService, s3: any GlacierS3Client) async throws -> BackupJob {
        let backupEngine = BackupEngine(
            computerName: { "Test Mac" },
            scanner: FileScanner(),
            fileManager: .default,
            database: database,
            glacierClientFactory: { _, _, _, _, db in
                GlacierClient(s3Client: s3, database: db)
            }
        )
        let settings = AppState.Settings(
            awsAccessKey: "access",
            awsSecretKey: "secret",
            awsRegion: "us-east-1",
            bucket: "bucket",
            sourcePath: sourceRoot.path
        )
        let job = await MainActor.run {
            BackupJob(sourceRoot: sourceRoot.path, bucket: "bucket")
        }

        try await backupEngine.run(job: job, settings: settings)

        await MainActor.run {
            XCTAssertEqual(job.status, .completed)
        }
        return job
    }

    private func makeTempDirectory() throws -> URL {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("IceVaultTests-Prefix-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        return directory
    }

    private func makeDatabaseService() throws -> DatabaseService {
        let directory = try makeTempDirectory()
        return try DatabaseService(databaseURL: directory.appendingPathComponent("icevault.sqlite"))
    }
}

/// Forwards to `MockBackupEngineS3Client`, but reports objects under the given prefixes when listed.
private final class PrefixOccupiedS3Client: GlacierS3Client {
    let inner: MockBackupEngineS3Client
    let occupiedPrefixes: Set<String>
    private(set) var listedPrefixes: [String] = []

    init(inner: MockBackupEngineS3Client, occupiedPrefixes: Set<String>) {
        self.inner = inner
        self.occupiedPrefixes = occupiedPrefixes
    }

    func listObjectsV2(input: ListObjectsV2Input) async throws -> ListObjectsV2Output {
        let prefix = input.prefix ?? ""
        listedPrefixes.append(prefix)
        return ListObjectsV2Output(keyCount: occupiedPrefixes.contains(prefix) ? 1 : 0)
    }

    func createMultipartUpload(input: CreateMultipartUploadInput) async throws -> CreateMultipartUploadOutput {
        try await inner.createMultipartUpload(input: input)
    }

    func uploadPart(input: UploadPartInput) async throws -> UploadPartOutput {
        try await inner.uploadPart(input: input)
    }

    func completeMultipartUpload(input: CompleteMultipartUploadInput) async throws -> CompleteMultipartUploadOutput {
        try await inner.completeMultipartUpload(input: input)
    }

    func abortMultipartUpload(input: AbortMultipartUploadInput) async throws -> AbortMultipartUploadOutput {
        try await inner.abortMultipartUpload(input: input)
    }

    func listParts(input: ListPartsInput) async throws -> ListPartsOutput {
        try await inner.listParts(input: input)
    }

    func putObject(input: PutObjectInput) async throws -> PutObjectOutput {
        try await inner.putObject(input: input)
    }

    func headObject(input: HeadObjectInput) async throws -> HeadObjectOutput {
        try await inner.headObject(input: input)
    }

    func headBucket(input: HeadBucketInput) async throws -> HeadBucketOutput {
        try await inner.headBucket(input: input)
    }

    func getBucketVersioning(input: GetBucketVersioningInput) async throws -> GetBucketVersioningOutput {
        try await inner.getBucketVersioning(input: input)
    }
}
