/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

//! The source NAR, written from the tracked files where they are.
//!
//! The NAR of an upload holds the tracked files only: no `.git`, nothing untracked or ignored.
//! Packing a directory needs a second tree with exactly those files, a copy of the whole
//! checkout per call; walking the list of tracked paths instead reads every file once and
//! writes nothing. The bytes are the ones the directory serialiser gives for that copy, so
//! the source's store path does not change.

use crate::commands::build::TrackedFile;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;

const READ_BUFFER_SIZE: usize = 1024 * 1024;

/// A tracked path that could not be read into the NAR.
#[derive(Debug)]
pub(crate) struct PackError {
    pub(crate) path: String,
    pub(crate) reason: io::Error,
}

/// The size and the blake3 hash of a source NAR.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NarDigest {
    pub(crate) len: u64,
    pub(crate) hash: String,
}

enum Node<'a> {
    Directory(BTreeMap<&'a [u8], Node<'a>>),
    Entry(&'a TrackedFile),
}

/// Writes the NAR of a directory that holds `entries` at their paths: regular files with
/// their executable bit, symlinks as symlinks, directory entries in byte order of their names.
pub(crate) fn write_source_nar(
    entries: &[TrackedFile],
    sink: &mut impl Write,
) -> Result<(), PackError> {
    let mut root = BTreeMap::new();
    for entry in entries {
        insert(&mut root, entry);
    }
    let mut buffer = vec![0u8; READ_BUFFER_SIZE];
    let unnamed = |reason| PackError {
        path: String::new(),
        reason,
    };
    put(sink, b"nix-archive-1").map_err(unnamed)?;
    write_node(&Node::Directory(root), sink, &mut buffer)
}

/// The size and hash of the NAR `write_source_nar` gives, without holding the NAR.
pub(crate) fn digest_source_nar(entries: &[TrackedFile]) -> Result<NarDigest, PackError> {
    let mut sink = DigestSink {
        hasher: blake3::Hasher::new(),
        len: 0,
    };
    write_source_nar(entries, &mut sink)?;
    Ok(NarDigest {
        len: sink.len,
        hash: sink.hasher.finalize().to_hex().to_string(),
    })
}

struct DigestSink {
    hasher: blake3::Hasher,
    len: u64,
}

impl Write for DigestSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.hasher.update(bytes);
        self.len += bytes.len() as u64;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn insert<'a>(root: &mut BTreeMap<&'a [u8], Node<'a>>, entry: &'a TrackedFile) {
    let mut directory = root;
    let mut names = entry.path.split('/').filter(|name| !name.is_empty());
    let Some(mut name) = names.next() else {
        return;
    };
    for next in names {
        let node = directory
            .entry(entry_name(name))
            .or_insert_with(|| Node::Directory(BTreeMap::new()));
        // A path below a path that is a file elsewhere in the list cannot be checked out;
        // the directory wins, as it does when both are written to one tree.
        if let Node::Entry(_) = node {
            *node = Node::Directory(BTreeMap::new());
        }
        let Node::Directory(children) = node else {
            return;
        };
        directory = children;
        name = next;
    }
    directory.insert(entry_name(name), Node::Entry(entry));
}

/// The directory serialiser drops Nix's case-hack suffix from names on macOS.
fn entry_name(name: &str) -> &[u8] {
    #[cfg(target_os = "macos")]
    if let Some(position) = name.rfind(harmonia_file_nar::archive::CASE_HACK_SUFFIX) {
        return &name.as_bytes()[..position];
    }
    name.as_bytes()
}

fn write_node(node: &Node<'_>, sink: &mut impl Write, buffer: &mut [u8]) -> Result<(), PackError> {
    match node {
        Node::Directory(children) => {
            let unnamed = |reason| PackError {
                path: String::new(),
                reason,
            };
            put(sink, b"(").map_err(unnamed)?;
            put(sink, b"type").map_err(unnamed)?;
            put(sink, b"directory").map_err(unnamed)?;
            for (name, child) in children {
                put(sink, b"entry").map_err(unnamed)?;
                put(sink, b"(").map_err(unnamed)?;
                put(sink, b"name").map_err(unnamed)?;
                put(sink, name).map_err(unnamed)?;
                put(sink, b"node").map_err(unnamed)?;
                write_node(child, sink, buffer)?;
                put(sink, b")").map_err(unnamed)?;
            }
            put(sink, b")").map_err(unnamed)
        }
        Node::Entry(entry) => write_entry(entry, sink, buffer).map_err(|reason| PackError {
            path: entry.path.clone(),
            reason,
        }),
    }
}

fn write_entry(entry: &TrackedFile, sink: &mut impl Write, buffer: &mut [u8]) -> io::Result<()> {
    put(sink, b"(")?;
    put(sink, b"type")?;
    match &entry.link_target {
        Some(target) => {
            put(sink, b"symlink")?;
            put(sink, b"target")?;
            put(sink, target.as_os_str().as_bytes())?;
        }
        None => write_regular_file(&entry.abs, sink, buffer)?,
    }
    put(sink, b")")
}

fn write_regular_file(path: &Path, sink: &mut impl Write, buffer: &mut [u8]) -> io::Result<()> {
    let mut file = File::open(path)?;
    let metadata = file.metadata()?;
    put(sink, b"regular")?;
    if metadata.permissions().mode() & 0o100 != 0 {
        put(sink, b"executable")?;
        put(sink, b"")?;
    }
    put(sink, b"contents")?;
    // The size goes in front of the content: a file that changes under the reader must not
    // shift what follows it.
    let size = metadata.len();
    sink.write_all(&size.to_le_bytes())?;
    let mut left = size;
    while left > 0 {
        let want = buffer
            .len()
            .min(usize::try_from(left).unwrap_or(usize::MAX));
        let read = file.read(&mut buffer[..want])?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "the file shrank while it was read",
            ));
        }
        sink.write_all(&buffer[..read])?;
        left -= read as u64;
    }
    pad(sink, size)
}

/// A NAR string: the length as 64 bits little endian, the bytes, zeros up to a multiple of 8.
fn put(sink: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    sink.write_all(&(bytes.len() as u64).to_le_bytes())?;
    sink.write_all(bytes)?;
    pad(sink, bytes.len() as u64)
}

fn pad(sink: &mut impl Write, len: u64) -> io::Result<()> {
    let padding = (8 - len % 8) % 8;
    sink.write_all(&[0u8; 8][..padding as usize])
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt as _;
    use harmonia_file_nar::NarByteStream;
    use std::path::PathBuf;

    /// The NAR the directory serialiser gives for `root`.
    async fn directory_nar(root: &Path) -> Vec<u8> {
        let mut stream = NarByteStream::new(root.to_path_buf());
        let mut nar = Vec::new();
        while let Some(chunk) = stream.next().await {
            nar.extend_from_slice(&chunk.expect("the directory packs"));
        }
        nar
    }

    fn tracked(root: &Path, path: &str) -> TrackedFile {
        let abs = root.join(path);
        let link_target = abs
            .symlink_metadata()
            .expect("the path exists")
            .is_symlink()
            .then(|| std::fs::read_link(&abs).expect("the link reads"));
        TrackedFile {
            path: path.to_string(),
            abs,
            link_target,
        }
    }

    fn write_file(root: &Path, path: &str, content: &[u8], mode: u32) {
        let abs = root.join(path);
        std::fs::create_dir_all(abs.parent().expect("a parent")).expect("the directory");
        std::fs::write(&abs, content).expect("the file");
        std::fs::set_permissions(&abs, std::fs::Permissions::from_mode(mode)).expect("the mode");
    }

    #[tokio::test]
    async fn the_nar_of_the_tracked_files_is_the_nar_of_a_directory_that_holds_only_them() {
        let dir = tempfile::tempdir().expect("a directory");
        let root = dir.path();
        let big: Vec<u8> = (0..3 * READ_BUFFER_SIZE + 5)
            .map(|i| (i % 251) as u8)
            .collect();
        // Names that sort differently as whole paths than as directory entries, sizes around
        // the padding, an executable, an empty file, links that dangle or leave the tree.
        let files: [(&str, &[u8], u32); 10] = [
            ("flake.nix", b"{ }\n", 0o644),
            ("a/b", b"1234567", 0o644),
            ("a.b", b"12345678", 0o644),
            ("a-b/c", b"123456789", 0o600),
            ("a/z/deep/er/file", b"x", 0o644),
            ("bin/run", b"#!/bin/sh\n", 0o755),
            ("bin/group-only", b"#!/bin/sh\n", 0o654),
            ("empty", b"", 0o644),
            ("B", b"upper sorts first", 0o644),
            ("big", &big, 0o644),
        ];
        let mut paths: Vec<&str> = Vec::new();
        for (path, content, mode) in files {
            write_file(root, path, content, mode);
            paths.push(path);
        }
        for (path, target) in [
            ("link", "a/b"),
            ("a/up", "../flake.nix"),
            ("dangling", "nowhere/at/all"),
            ("outside", "/etc/hostname"),
            ("to-directory", "a"),
        ] {
            std::os::unix::fs::symlink(target, root.join(path)).expect("the link");
            paths.push(path);
        }
        let want = directory_nar(root).await;

        // In the order of a git index (whole paths in byte order), then with what a
        // checkout holds besides the tracked files.
        paths.sort_unstable();
        let entries: Vec<TrackedFile> = paths.iter().map(|path| tracked(root, path)).collect();
        write_file(root, "untracked", b"not in the index", 0o644);
        write_file(root, ".git/HEAD", b"ref: refs/heads/main\n", 0o644);
        let mut got = Vec::new();
        write_source_nar(&entries, &mut got).expect("the files pack");

        assert!(got == want, "the two NARs differ");
        let digest = digest_source_nar(&entries).expect("the files pack");
        assert_eq!(digest.len, want.len() as u64);
        assert_eq!(digest.hash, blake3::hash(&want).to_hex().to_string());
    }

    #[tokio::test]
    async fn no_tracked_file_is_an_empty_directory() {
        let dir = tempfile::tempdir().expect("a directory");
        let mut got = Vec::new();
        write_source_nar(&[], &mut got).expect("nothing packs");
        assert_eq!(got, directory_nar(dir.path()).await);
    }

    #[test]
    fn a_tracked_file_that_cannot_be_read_is_named() {
        let entries = [TrackedFile {
            path: "gone/file".to_string(),
            abs: PathBuf::from("/nonexistent/gone/file"),
            link_target: None,
        }];
        let error = digest_source_nar(&entries).expect_err("the file is missing");
        assert_eq!(error.path, "gone/file");
        assert_eq!(error.reason.kind(), io::ErrorKind::NotFound);
    }
}
