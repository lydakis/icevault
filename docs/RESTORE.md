# Restoring files from IceVault

IceVault stores files in S3 Glacier Deep Archive. That is very cheap to store, but files can't be downloaded
straight away: S3 first has to make a temporary readable copy, which takes **up to 12 hours (Standard)** or
**up to 48 hours (Bulk)**. Plan for that: IceVault is the offsite copy, not the fastest way back. Keep a local
backup such as Time Machine for everyday "I deleted a file" moments.

Do a test restore of a small folder right after your first backup, so you know the steps work before you need them.

## What you need

- The AWS CLI v2 (`brew install awscli`).
- A login that can restore. The IceVault backup key is deliberately limited and cannot restore. Use an admin
  profile (`aws configure --profile admin` or `aws configure sso --profile admin`) that has at least:
  `s3:ListBucket`, `s3:GetObject`, `s3:RestoreObject` (and `s3:ListBucketVersions` + `s3:GetObjectVersion`
  to restore older versions).
- The bucket name and, optionally, the folder you want back (see "Where your files are in the bucket" below).

## Where your files are in the bucket

Each folder IceVault backs up gets its own folder in the bucket, named after the Mac and the backed-up folder,
so backing up a second folder (or a second Mac) to the same bucket never overwrites the first. If the Mac is
called "Sam's MacBook Pro" and IceVault backs up `/Users/sam`, the file `/Users/sam/Documents/Taxes/2025.pdf`
is stored as `Sam-s-MacBook-Pro/sam/Documents/Taxes/2025.pdf`. Spaces and punctuation in the names become `-`.
If that folder is already taken, for example because two backed-up folders have the same name or another
Mac sharing the bucket already uses it, IceVault adds `-2`, `-3` and so on (for example `Sam-s-MacBook-Pro/Photos-2`).

IceVault Settings shows the exact folder under "Source & Filters". You can also list what is in the bucket:

```bash
aws s3 ls s3://my-backups/ --profile admin                      # one folder per Mac
aws s3 ls s3://my-backups/Sam-s-MacBook-Pro/ --profile admin    # one folder per backed-up folder
```

Folders that an earlier IceVault version had already backed up stay where they were, at the top level of the
bucket (`Documents/Taxes/2025.pdf` in the example above), and keep being backed up there. Settings then says
"Stored at the top level of the bucket". Folders added later still get their own folder.

The folder is fixed the first time a folder is backed up, so renaming the Mac later doesn't move anything.

## Restore a folder (or everything)

From the IceVault repository folder (or download [`scripts/restore.sh`](../scripts/restore.sh) on its own):

```bash
# 1. Ask S3 to make readable copies (Bulk is cheapest; add --tier Standard for up to 12 hours)
scripts/restore.sh request --bucket my-backups --prefix "Sam-s-MacBook-Pro/sam/Documents/Taxes" --profile admin

# 2. A few hours later, check progress. Wait until everything shows READY.
scripts/restore.sh status --bucket my-backups --prefix "Sam-s-MacBook-Pro/sam/Documents/Taxes" --profile admin

# 3. Download to a new folder (never straight over your live files)
scripts/restore.sh download --bucket my-backups --prefix "Sam-s-MacBook-Pro/sam/Documents/Taxes" --dest ~/Restored --profile admin

# 4. Check every downloaded file against the SHA-256 IceVault recorded when it uploaded it
scripts/restore.sh verify --bucket my-backups --prefix "Sam-s-MacBook-Pro/sam/Documents/Taxes" --dest ~/Restored --profile admin
```

`--prefix` is the path in the bucket, so it starts with the Mac and folder names. Files land in `--dest` under
that same path (`~/Restored/Sam-s-MacBook-Pro/sam/Documents/Taxes/...`). Use `--prefix "Sam-s-MacBook-Pro/sam"`
to restore one whole backed-up folder, or leave out `--prefix` to restore everything in the bucket. The script skips, and warns about, any file whose name contains a
tab or line break (the AWS CLI's listing can't represent those safely); restore those with the single-file
commands under "Restore an older version of a file", leaving out `--version-id`. The restored copies stay readable for 7 days (`--days` changes that),
then S3 deletes the temporary copies; the archived originals are untouched.

`verify` reports, per file:

| Result | Meaning |
| --- | --- |
| `OK` | The file matches what IceVault uploaded. |
| `MISMATCH` | The file differs from the recorded hash. Don't trust it; try an older version (below). |
| `MISSING` | The file wasn't downloaded. Usually it wasn't restored yet: rerun `status`, then `download`. |
| `NO_HASH` | IceVault had no hash for this file at upload time, so it can't be checked. It may still be fine. |

## Restore an older version of a file

When bucket versioning is on (IceVault requires it), every change keeps the previous copy. To get one back:

```bash
# List the versions of a file, newest first
aws s3api list-object-versions --bucket my-backups --prefix "Sam-s-MacBook-Pro/sam/Documents/Taxes/2025.pdf" --profile admin \
  --query 'Versions[].[VersionId,LastModified,Size]' --output table

# Request a restore of one version
aws s3api restore-object --bucket my-backups --key "Sam-s-MacBook-Pro/sam/Documents/Taxes/2025.pdf" --version-id <VersionId> \
  --restore-request '{"Days":7,"GlacierJobParameters":{"Tier":"Bulk"}}' --profile admin

# After it's ready (check with head-object --version-id ... --query Restore), download it
aws s3api get-object --bucket my-backups --key "Sam-s-MacBook-Pro/sam/Documents/Taxes/2025.pdf" --version-id <VersionId> \
  ~/Restored/2025.pdf --profile admin
```

A file deleted from your Mac stays in the bucket: IceVault never deletes anything in S3.

## What it costs (approximate, us-east-1)

| Item | Bulk | Standard |
| --- | --- | --- |
| Time to ready | up to 48 hours | up to 12 hours |
| Retrieval | about $2.50 per TB | about $20 per TB |
| Requests | about $0.025 per 1,000 files | about $0.10 per 1,000 files |
| Download to your Mac | about $90 per TB after the first 100 GB each month | same |

Check current prices on the [S3 pricing page](https://aws.amazon.com/s3/pricing/). Restoring a whole 1 TB backup
with Bulk costs roughly $90 to $100, almost all of it the download.

## What IceVault does not keep

IceVault backs up regular files only. It does not keep empty folders, symbolic links, file permissions, tags,
or other extended attributes. Hidden files (names starting with `.`) are skipped unless you turned on
"Include hidden files" in Settings.
