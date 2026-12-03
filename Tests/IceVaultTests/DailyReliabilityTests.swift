import AWSS3
import CryptoKit
import Foundation
import XCTest
@testable import IceVault

/// Regression tests for problems that would make a daily backup look fine when it isn't.
final class DailyReliabilityTests: XCTestCase {
    // MARK: - Headless outcome

    func testHeadlessOutcomeFailsWhenNoBackupRan() {
        let outcome = HeadlessBackupOutcome.evaluate(
            entry: nil,
            authenticationPromptMessage: "SSO login is required for profile 'dev'."
        )

        XCTAssertEqual(outcome, .failed("Backup did not start: SSO login is required for profile 'dev'."))
        XCTAssertEqual(outcome.exitCode, 1)
        XCTAssertNotNil(outcome.notification)
    }

    func testHeadlessOutcomeReportsWarningsButExitsZero() {
        let entry = makeHistoryEntry(status: .completed, warnings: ["3 items could not be read."])

        let outcome = HeadlessBackupOutcome.evaluate(entry: entry, authenticationPromptMessage: nil)

        XCTAssertEqual(outcome, .completedWithWarnings(["3 items could not be read."]))
        XCTAssertEqual(outcome.exitCode, 0)
        XCTAssertEqual(outcome.notification?.title, "IceVault: backup finished with warnings")
    }

    func testHeadlessOutcomeCompletedAndFailed() {
        let completed = HeadlessBackupOutcome.evaluate(
            entry: makeHistoryEntry(status: .completed),
            authenticationPromptMessage: nil
        )
        XCTAssertEqual(completed, .completed)
        XCTAssertEqual(completed.exitCode, 0)
        XCTAssertNil(completed.notification)

        let failed = HeadlessBackupOutcome.evaluate(
            entry: makeHistoryEntry(status: .failed, error: "S3 putObject failed"),
            authenticationPromptMessage: nil
        )
        XCTAssertEqual(failed, .failed("S3 putObject failed"))
        XCTAssertEqual(failed.exitCode, 1)
    }

    func testHistoryEntryWarningsRoundTripAndDecodeFromOlderEntries() throws {
        let entry = makeHistoryEntry(status: .completed, warnings: ["one", "two"])
        let decoded = try JSONDecoder().decode(BackupHistoryEntry.self, from: JSONEncoder().encode(entry))
        XCTAssertEqual(decoded.warnings, ["one", "two"])

        let legacy = makeHistoryEntry(status: .completed)
        var legacyJSON = try XCTUnwrap(
            JSONSerialization.jsonObject(with: JSONEncoder().encode(legacy)) as? [String: Any]
        )
        legacyJSON.removeValue(forKey: "warnings")
        let decodedLegacy = try JSONDecoder().decode(
            BackupHistoryEntry.self,
            from: JSONSerialization.data(withJSONObject: legacyJSON)
        )
        XCTAssertEqual(decodedLegacy.warnings, [])
    }

    // MARK: - Bucket versioning

    func testRunRefusesBucketWithoutVersioning() async throws {
        let fixture = try await makeFixture(files: ["file.txt": "data"])
        defer { fixture.cleanUp() }
        let job = fixture.job
        fixture.s3.bucketVersioningStatus = .suspended

        do {
            try await fixture.engine.run(job: job, settings: fixture.settings)
            XCTFail("Expected the backup to refuse an unversioned bucket")
        } catch let error as BackupEngineError {
            guard case .bucketVersioningNotEnabled(let bucket, let state) = error else {
                return XCTFail("Unexpected error: \(error)")
            }
            XCTAssertEqual(bucket, "bucket")
            XCTAssertEqual(state, .suspended)
        }

        XCTAssertEqual(fixture.s3.putObjectInputs.count, 0)
        await MainActor.run {
            XCTAssertEqual(job.status, .failed)
            XCTAssertTrue(job.error?.contains("Versioning") == true)
        }
    }

    func testRunTreatsNeverEnabledVersioningAsDisabled() async throws {
        let fixture = try await makeFixture(files: ["file.txt": "data"])
        defer { fixture.cleanUp() }
        let job = fixture.job
        fixture.s3.bucketVersioningStatus = nil

        do {
            try await fixture.engine.run(job: job, settings: fixture.settings)
            XCTFail("Expected the backup to refuse an unversioned bucket")
        } catch BackupEngineError.bucketVersioningNotEnabled(_, let state) {
            XCTAssertEqual(state, .disabled)
        }
    }

    func testRunAllowsUnversionedBucketWhenOptedInAndWarns() async throws {
        let fixture = try await makeFixture(files: ["file.txt": "data"])
        defer { fixture.cleanUp() }
        let job = fixture.job
        fixture.s3.bucketVersioningStatus = .suspended
        var settings = fixture.settings
        settings.allowUnversionedBucket = true

        try await fixture.engine.run(job: job, settings: settings)

        XCTAssertEqual(fixture.s3.putObjectInputs.count, 1)
        await MainActor.run {
            XCTAssertEqual(job.status, .completed)
            XCTAssertEqual(job.warnings.count, 1)
            XCTAssertTrue(job.warnings.first?.contains("Versioning is off") == true)
        }
    }

    func testRunWarnsWhenVersioningCannotBeChecked() async throws {
        let fixture = try await makeFixture(files: ["file.txt": "data"])
        defer { fixture.cleanUp() }
        let job = fixture.job
        fixture.s3.bucketVersioningError = MockHTTPStatusCodeError(
            statusCode: .forbidden,
            message: "Access Denied",
            awsErrorCode: "AccessDenied"
        )

        try await fixture.engine.run(job: job, settings: fixture.settings)

        XCTAssertEqual(fixture.s3.putObjectInputs.count, 1)
        await MainActor.run {
            XCTAssertEqual(job.status, .completed)
            XCTAssertTrue(job.warnings.contains { $0.contains("s3:GetBucketVersioning") })
        }
    }

    // MARK: - Unreadable folders

    func testRunWarnsAboutUnreadableSubfolderAndBacksUpTheRest() async throws {
        try XCTSkipIf(getuid() == 0, "Permission checks don't apply to root")
        let fixture = try await makeFixture(files: ["readable.txt": "ok", "Private/secret.txt": "hidden"])
        defer { fixture.cleanUp() }
        let job = fixture.job
        let privateFolder = fixture.sourceRoot.appendingPathComponent("Private")
        try FileManager.default.setAttributes([.posixPermissions: 0o000], ofItemAtPath: privateFolder.path)
        defer { try? FileManager.default.setAttributes([.posixPermissions: 0o755], ofItemAtPath: privateFolder.path) }

        try await fixture.engine.run(job: job, settings: fixture.settings)

        XCTAssertEqual(fixture.s3.putObjectInputs.map(\.key), ["readable.txt"])
        await MainActor.run {
            XCTAssertEqual(job.status, .completed)
            XCTAssertEqual(job.warnings.count, 1)
            XCTAssertTrue(job.warnings.first?.contains("1 item could not be read") == true)
            XCTAssertTrue(job.warnings.first?.contains("Private") == true)
            XCTAssertTrue(job.historyEntry().hasWarnings)
        }
    }

    func testRunFailsWhenSourceFolderIsUnreadable() async throws {
        try XCTSkipIf(getuid() == 0, "Permission checks don't apply to root")
        let fixture = try await makeFixture(files: ["file.txt": "data"])
        defer { fixture.cleanUp() }
        let job = fixture.job

        // First run records the file in the inventory.
        try await fixture.engine.run(job: job, settings: fixture.settings)
        XCTAssertEqual(try fixture.database.fileCount(), 1)

        try FileManager.default.setAttributes([.posixPermissions: 0o000], ofItemAtPath: fixture.sourceRoot.path)
        defer { try? FileManager.default.setAttributes([.posixPermissions: 0o755], ofItemAtPath: fixture.sourceRoot.path) }

        let secondJob = await MainActor.run { [sourcePath = fixture.sourceRoot.path] in
            BackupJob(sourceRoot: sourcePath, bucket: "bucket")
        }
        do {
            try await fixture.engine.run(job: secondJob, settings: fixture.settings)
            XCTFail("Expected an unreadable source folder to fail the backup")
        } catch BackupEngineError.sourceUnreadable(let path, _) {
            XCTAssertEqual(path, fixture.sourceRoot.path)
        }

        // The inventory must not be wiped just because the folder couldn't be read.
        XCTAssertEqual(try fixture.database.fileCount(), 1)
        await MainActor.run {
            XCTAssertEqual(secondJob.status, .failed)
            XCTAssertTrue(secondJob.error?.contains("Full Disk Access") == true)
        }
    }

    func testScanIssueCollectorSummaryCapsExamples() {
        let collector = ScanIssueCollector()
        XCTAssertNil(collector.summary())

        struct Unreadable: Error {}
        for index in 0..<(ScanIssueCollector.maximumRecordedIssues + 5) {
            collector.record(relativePath: "Folder \(index)", error: Unreadable())
        }

        XCTAssertEqual(collector.count, ScanIssueCollector.maximumRecordedIssues + 5)
        XCTAssertEqual(collector.issues.count, ScanIssueCollector.maximumRecordedIssues)
        XCTAssertNil(collector.rootUnreadable)
        let summary = collector.summary() ?? ""
        XCTAssertTrue(summary.hasPrefix("25 items could not be read"))
        XCTAssertTrue(summary.contains("Folder 0, Folder 1, Folder 2"))
        XCTAssertFalse(summary.contains("Folder 3"))
    }

    // MARK: - Remote audit

    func testRunWarnsWhenRemoteAuditIsRefused() async throws {
        let fixture = try await makeFixture(files: ["file.txt": "data"])
        defer { fixture.cleanUp() }
        let job = fixture.job

        try await fixture.engine.run(job: job, settings: fixture.settings)
        XCTAssertEqual(fixture.s3.putObjectInputs.count, 1)

        // Simulate an IAM policy without s3:GetObject: every HeadObject is refused.
        fixture.s3.defaultHeadObjectError = MockHTTPStatusCodeError(statusCode: .forbidden)
        let secondJob = await MainActor.run { [sourcePath = fixture.sourceRoot.path] in
            BackupJob(sourceRoot: sourcePath, bucket: "bucket")
        }
        try await fixture.engine.run(job: secondJob, settings: fixture.settings)

        XCTAssertEqual(fixture.s3.putObjectInputs.count, 1)
        await MainActor.run {
            XCTAssertEqual(secondJob.status, .completed)
            XCTAssertTrue(secondJob.warnings.contains { $0.contains("S3 refused to confirm 1") })
        }
    }

    // MARK: - Run lock

    func testRunIsRejectedWhileAnotherBackupHoldsTheLock() async throws {
        let fixture = try await makeFixture(files: ["file.txt": "data"])
        defer { fixture.cleanUp() }
        let job = fixture.job

        let heldLock = try XCTUnwrap(
            try BackupRunLock.acquire(at: BackupEngine.runLockURL(for: fixture.database))
        )

        do {
            try await fixture.engine.run(job: job, settings: fixture.settings)
            XCTFail("Expected the second backup to be rejected")
        } catch BackupEngineError.anotherBackupRunning {
            // expected
        }
        XCTAssertEqual(fixture.s3.putObjectInputs.count, 0)

        heldLock.release()
        let secondJob = await MainActor.run { [sourcePath = fixture.sourceRoot.path] in
            BackupJob(sourceRoot: sourcePath, bucket: "bucket")
        }
        try await fixture.engine.run(job: secondJob, settings: fixture.settings)
        XCTAssertEqual(fixture.s3.putObjectInputs.count, 1)

        // The lock is released when a run finishes, so a later run can take it.
        let relock = try BackupRunLock.acquire(at: BackupEngine.runLockURL(for: fixture.database))
        XCTAssertNotNil(relock)
        relock?.release()
    }

    // MARK: - Remote audit interval

    func testRemoteAuditSkipsFilesVerifiedWithinInterval() async throws {
        let fixture = try await makeFixture(files: ["file.txt": "data"])
        defer { fixture.cleanUp() }
        let job = fixture.job

        try await fixture.engine.run(job: job, settings: fixture.settings)
        XCTAssertEqual(fixture.s3.putObjectInputs.count, 1)

        let payload = Data("data".utf8)
        let hash = SHA256.hash(data: payload).map { String(format: "%02x", $0) }.joined()
        fixture.s3.headObjectOutputsByKey["file.txt"] = HeadObjectOutput(
            contentLength: payload.count,
            metadata: [GlacierClient.sha256MetadataKey: hash],
            storageClass: .deepArchive
        )

        // Second run audits the file once and records the verification.
        let headCountBefore = fixture.s3.headObjectInputs.count
        try await runAgain(fixture)
        XCTAssertEqual(fixture.s3.headObjectInputs.count, headCountBefore + 1)
        XCTAssertNotNil(try fixture.database.allFiles().first?.remoteVerifiedAt)

        // Third run, the same day, doesn't check it again.
        try await runAgain(fixture)
        XCTAssertEqual(fixture.s3.headObjectInputs.count, headCountBefore + 1)
        XCTAssertEqual(fixture.s3.putObjectInputs.count, 1)

        // Once the interval has passed, it is checked again.
        var record = try XCTUnwrap(fixture.database.allFiles().first)
        record.remoteVerifiedAt = Date().addingTimeInterval(-BackupEngine.remoteAuditInterval - 60)
        try fixture.database.updateFile(record)
        try await runAgain(fixture)
        XCTAssertEqual(fixture.s3.headObjectInputs.count, headCountBefore + 2)
    }

    func testRemoteAuditRechecksFilesVerifiedAgainstAnotherBucket() async throws {
        let fixture = try await makeFixture(files: ["file.txt": "data"])
        defer { fixture.cleanUp() }

        try await fixture.engine.run(job: fixture.job, settings: fixture.settings)
        let payload = Data("data".utf8)
        let hash = SHA256.hash(data: payload).map { String(format: "%02x", $0) }.joined()
        fixture.s3.headObjectOutputsByKey["file.txt"] = HeadObjectOutput(
            contentLength: payload.count,
            metadata: [GlacierClient.sha256MetadataKey: hash],
            storageClass: .deepArchive
        )
        try await runAgain(fixture)
        let headCountAfterAudit = fixture.s3.headObjectInputs.count

        // Pretend the recent verification was made against a different bucket.
        var record = try XCTUnwrap(fixture.database.allFiles().first)
        XCTAssertNotNil(record.remoteVerifiedBucket)
        record.remoteVerifiedBucket = "some-old-bucket"
        try fixture.database.updateFile(record)

        try await runAgain(fixture)
        XCTAssertEqual(fixture.s3.headObjectInputs.count, headCountAfterAudit + 1)
    }

    private func runAgain(_ fixture: Fixture) async throws {
        let job = await MainActor.run { [sourcePath = fixture.sourceRoot.path] in
            BackupJob(sourceRoot: sourcePath, bucket: "bucket")
        }
        try await fixture.engine.run(job: job, settings: fixture.settings)
        await MainActor.run {
            XCTAssertEqual(job.status, .completed)
        }
    }

    // MARK: - Exclusions

    func testExclusionMatcherNamesAndPaths() {
        let matcher = ExclusionMatcher(patterns: ["node_modules", "*.tmp", "/Library/Caches/", "  ", "Projects/*/build"])

        XCTAssertEqual(matcher.patterns, ["node_modules", "*.tmp", "Library/Caches", "Projects/*/build"])
        XCTAssertTrue(matcher.excludes(relativePath: "node_modules"))
        XCTAssertTrue(matcher.excludes(relativePath: "Projects/app/node_modules"))
        XCTAssertTrue(matcher.excludes(relativePath: "Documents/draft.tmp"))
        XCTAssertTrue(matcher.excludes(relativePath: "Library/Caches"))
        XCTAssertTrue(matcher.excludes(relativePath: "Projects/app/build"))
        XCTAssertFalse(matcher.excludes(relativePath: "Projects/app/src/build.swift"))
        XCTAssertFalse(matcher.excludes(relativePath: "Documents/Library/Caches"))
        XCTAssertFalse(matcher.excludes(relativePath: "Library/Preferences"))
        XCTAssertFalse(matcher.excludes(relativePath: "node_modules_notes.txt"))
        XCTAssertFalse(ExclusionMatcher(patterns: []).excludes(relativePath: "anything"))
    }

    func testRunSkipsExcludedFilesAndFolders() async throws {
        let fixture = try await makeFixture(files: [
            "keep.txt": "keep",
            "app/node_modules/pkg/index.js": "skip",
            "Library/Caches/blob.bin": "skip",
            "Library/Preferences/settings.plist": "keep",
            "scratch.tmp": "skip"
        ])
        defer { fixture.cleanUp() }
        let job = fixture.job
        var settings = fixture.settings
        settings.excludePatterns = ["node_modules", "Library/Caches", "*.tmp"]

        try await fixture.engine.run(job: job, settings: settings)

        let uploadedKeys = Set(fixture.s3.putObjectInputs.compactMap(\.key))
        XCTAssertEqual(uploadedKeys, ["keep.txt", "Library/Preferences/settings.plist"])
        await MainActor.run {
            XCTAssertEqual(job.status, .completed)
            XCTAssertEqual(job.discoveryEstimatedFiles, 2)
        }
    }

    func testSettingsDefaultExcludesDecodeForOlderSettings() throws {
        let legacyJSON = Data(#"{"awsRegion":"us-east-1","bucket":"b","sourcePath":"/tmp/s"}"#.utf8)
        let decoded = try JSONDecoder().decode(AppState.Settings.self, from: legacyJSON)
        XCTAssertEqual(decoded.excludePatterns, AppState.Settings.defaultExcludePatterns)
        XCTAssertFalse(decoded.allowUnversionedBucket)

        var custom = decoded
        custom.excludePatterns = []
        custom.allowUnversionedBucket = true
        let roundTripped = try JSONDecoder().decode(AppState.Settings.self, from: JSONEncoder().encode(custom))
        XCTAssertEqual(roundTripped.excludePatterns, [])
        XCTAssertTrue(roundTripped.allowUnversionedBucket)
    }

    // MARK: - Helpers

    private struct Fixture {
        let sourceRoot: URL
        let databaseDirectory: URL
        let database: DatabaseService
        let s3: MockBackupEngineS3Client
        let engine: BackupEngine
        let job: BackupJob
        let settings: AppState.Settings

        func cleanUp() {
            try? FileManager.default.removeItem(at: sourceRoot)
            try? FileManager.default.removeItem(at: databaseDirectory)
        }
    }

    private func makeFixture(files: [String: String]) async throws -> Fixture {
        let sourceRoot = try makeTemporaryDirectory(prefix: "IceVaultTests-Daily-Source")
        for (relativePath, contents) in files {
            let fileURL = sourceRoot.appendingPathComponent(relativePath)
            try FileManager.default.createDirectory(
                at: fileURL.deletingLastPathComponent(),
                withIntermediateDirectories: true
            )
            try Data(contents.utf8).write(to: fileURL)
        }

        let databaseDirectory = try makeTemporaryDirectory(prefix: "IceVaultTests-Daily-DB")
        let database = try DatabaseService(databaseURL: databaseDirectory.appendingPathComponent("icevault.sqlite"))
        let s3 = MockBackupEngineS3Client()
        let engine = BackupEngine(
            newSourceLayout: .bucketRoot,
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

        return Fixture(
            sourceRoot: sourceRoot,
            databaseDirectory: databaseDirectory,
            database: database,
            s3: s3,
            engine: engine,
            job: job,
            settings: settings
        )
    }

    private func makeHistoryEntry(
        status: BackupJob.Status,
        error: String? = nil,
        warnings: [String] = []
    ) -> BackupHistoryEntry {
        BackupHistoryEntry(
            id: UUID(),
            startedAt: Date(timeIntervalSince1970: 1_700_000_000),
            completedAt: Date(timeIntervalSince1970: 1_700_000_060),
            filesUploaded: 1,
            bytesUploaded: 4,
            status: status,
            sourceRoot: "/tmp/source",
            bucket: "bucket",
            error: error,
            warnings: warnings
        )
    }
}
