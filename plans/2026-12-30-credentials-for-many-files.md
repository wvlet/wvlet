# Credentials for Iceberg tables with many files

## Goals

- Other engines read tables with more files than an AWS session policy can name (about 15), with short-lived, read-only credentials.
- Nobody gets data that they can't read in Wvlet.

## Background

- The plan was to give out the table's folder, once a check shows that it holds nothing else.
- The check says no (`WritePrefixesTest`). The folder also has uncommitted files, files of the table on other branches, and files of another table that a branch created at the same version. New ones can come while credentials are valid.

## Design

Lane: Standard, approved by the user as an option per database that is off by default.

- An operator sets `"manyFiles": true` beside the `role` of a database in `databases.json`.
- Files that fit are named, as before. Otherwise the policy names the writes that made them, by the id that their file names start with.
- A committed write adds no files. On a cluster that holds for a task's committed attempt, so there the policy names attempts. The server lists each id, and uses it only if the loaded version has every file there. So the credentials reach the same files as names would.
- A table that still doesn't fit is refused, with what to do: write it again, which makes all files with one write.

## Alternatives and Why Not?

- The folder, refused while a branch exists: a branch or a failed write can come within the hour.
- A folder per branch and table: a change of the stored format, and uncommitted files would still be there.
