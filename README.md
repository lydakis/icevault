# IceVault 🧊

A lightweight macOS menu bar app for automated cold backups to AWS S3 Glacier Deep Archive.

IceVault focuses on low-cost archival backups with a native SwiftUI menu bar experience.

## Features

- Glacier Deep Archive uploads (`DEEP_ARCHIVE` storage class)
- Incremental sync using a local SQLite inventory
- Multipart uploads for large files (>100 MB)
- Resume-safe backup jobs with history
- Credential auto-detection (`Keychain` -> `~/.aws/credentials` -> env vars)
- Optional scheduled backups via LaunchAgent

## Requirements

- macOS 14+ (Sonoma)
- AWS account with S3 access
- Xcode 16+ (for Xcode workflow)
- Swift 6.1+ (for SwiftPM workflow)

## Build

```bash
swift build --disable-sandbox
```

## Run

```bash
swift run IceVault
```

Headless backup mode (used by LaunchAgent):

```bash
swift run IceVault --backup
```

## Quick Install (.app)

```bash
./scripts/build-app.sh && open build/IceVault.app
```

## Install via Homebrew

```bash
brew install --cask lydakis/icevault/icevault
```

Upgrade:

```bash
brew upgrade --cask lydakis/icevault/icevault
```

Uninstall:

```bash
brew uninstall --cask icevault
```

## Build DMG

```bash
./scripts/build-app.sh --dmg
```

Output:
- `build/IceVault.app`
- `build/IceVault-<version>-macos-<arch>.dmg`

Release-oriented options:

```bash
./scripts/build-app.sh --dmg --version 0.1.0 --arch arm64 --output-dir dist
```

## Manual Install

```bash
cp -R build/IceVault.app /Applications/
open /Applications/IceVault.app
```

## Bucket Setup (do this before the first backup)

1. Create a bucket in your chosen region.
2. Turn on **Bucket Versioning** (bucket > Properties > Bucket Versioning > Enable).
   IceVault refuses to back up to a bucket without versioning, because a changed or corrupted file
   would otherwise overwrite the only backup copy. (You can override this in Settings, but don't.)
3. Add a lifecycle rule that permanently deletes noncurrent versions after, for example, 180 days,
   so old versions don't pile up forever. Deep Archive bills each version for at least 180 days anyway.

## Least-Privilege IAM Policy

Replace `YOUR_BUCKET_NAME` with your bucket. This policy lets IceVault upload, check that uploaded files still
exist, clean up interrupted uploads and confirm versioning. It cannot delete objects or change bucket settings.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "IceVaultBucketAccess",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation",
        "s3:GetBucketVersioning",
        "s3:ListBucketMultipartUploads"
      ],
      "Resource": "arn:aws:s3:::YOUR_BUCKET_NAME"
    },
    {
      "Sid": "IceVaultObjectAccess",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts"
      ],
      "Resource": "arn:aws:s3:::YOUR_BUCKET_NAME/*"
    },
    {
      "Sid": "DenyObjectCreationIfNotDeepArchive",
      "Effect": "Deny",
      "Action": "s3:PutObject",
      "Resource": "arn:aws:s3:::YOUR_BUCKET_NAME/*",
      "Condition": {
        "Bool": { "s3:ObjectCreationOperation": "true" },
        "StringNotEquals": { "s3:x-amz-storage-class": "DEEP_ARCHIVE" }
      }
    }
  ]
}
```

Notes:

- `HeadBucket` and `HeadObject` are authorized by `s3:ListBucket` and `s3:GetObject`. Without them,
  "Test Connection" fails and IceVault can't confirm that backed-up files still exist.
- Multipart uploads (`CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`) are covered by `s3:PutObject`.
- `s3:GetObject` does not let this key read archived file contents: Deep Archive objects must be restored first,
  which needs `s3:RestoreObject`. Keep restore permissions on a separate admin login (see [docs/RESTORE.md](docs/RESTORE.md)).

## Restoring Files

See [docs/RESTORE.md](docs/RESTORE.md). Deep Archive restores take 12 to 48 hours, so IceVault is best used as an
offsite copy next to a local backup such as Time Machine. Do a test restore after your first backup.

## AWS Credentials Setup

IceVault credential resolution order is:

1. Keychain (credentials saved from IceVault Settings)
2. `~/.aws/credentials` (`[default]` profile)
3. `AWS_ACCESS_KEY_ID` + `AWS_SECRET_ACCESS_KEY` env vars

Region resolution uses:

1. Region set in IceVault Settings
2. `~/.aws/config` (`[default]` profile region)
3. `AWS_REGION` / `AWS_DEFAULT_REGION`

Recommended default for unattended backups:

- Use a dedicated IAM user (programmatic access only) with least-privilege bucket policy.
- Store access key + secret in IceVault (Keychain-backed).
- Use SSO profiles for interactive/admin workflows, not long-running unattended jobs.

### Option A: `aws configure`

```bash
aws configure
```

This writes:

- `~/.aws/credentials`
- `~/.aws/config`

### Option B: Manual files

`~/.aws/credentials`

```ini
[default]
aws_access_key_id = YOUR_ACCESS_KEY_ID
aws_secret_access_key = YOUR_SECRET_ACCESS_KEY
```

`~/.aws/config`

```ini
[default]
region = us-east-1
```

### Option C: Environment variables

```bash
export AWS_ACCESS_KEY_ID=YOUR_ACCESS_KEY_ID
export AWS_SECRET_ACCESS_KEY=YOUR_SECRET_ACCESS_KEY
export AWS_REGION=us-east-1
```

## Scheduled Backups

IceVault can install a LaunchAgent at:

- `~/Library/LaunchAgents/com.icevault.backup.plist`

The agent runs IceVault with:

- `--backup`

Supported intervals:

- Daily
- Weekly
- Custom (every N hours)

Configure this in the Settings UI under **Scheduling**.

Scheduled runs need **Full Disk Access** to read protected folders such as Documents, Desktop and Photos
(System Settings > Privacy & Security > Full Disk Access > add IceVault). Folders IceVault can't read are listed
as warnings in History rather than skipped silently, and a run that can't read the source folder at all fails.

If a scheduled backup fails or finishes with warnings, IceVault posts a notification. The menu bar app also
warns, at most once a day, when the last successful backup is more than two schedule intervals old (at least
48 hours). The scheduled run's log is at `~/Library/Logs/IceVault.launchagent.log`.

## Releases + Homebrew

Tagging `v*` on `main` triggers `.github/workflows/release.yml`, which:

1. Builds DMGs for `arm64` and `x86_64`
2. Signs the app with Developer ID and notarizes/staples app + DMG
3. Publishes both assets to the GitHub Release
4. Updates `lydakis/homebrew-icevault` with a new `Casks/icevault.rb`

Required secrets in `lydakis/icevault`:

- `APPLE_DEVELOPER_ID_CERTIFICATE_P12_BASE64`
- `APPLE_DEVELOPER_ID_CERTIFICATE_PASSWORD`
- `APPLE_DEVELOPER_ID_APPLICATION`
- `APP_STORE_CONNECT_API_KEY_P8`
- `APP_STORE_CONNECT_KEY_ID`
- `APP_STORE_CONNECT_ISSUER_ID`
- `GORELEASER_TOKEN` (preferred), or `HOMEBREW_TAP_GITHUB_TOKEN`

Detailed release steps: `docs/release.md`

## Screenshots

Screenshots will be added for:

- Menu bar status view
- Settings view (credentials + scheduling)
- Backup history view

## Contributing

1. Fork the repo.
2. Create a feature branch.
3. Make focused changes with clear commit messages.
4. Run `swift build --disable-sandbox` before opening a PR.
5. Open a pull request with a short summary and testing notes.

## License

MIT
