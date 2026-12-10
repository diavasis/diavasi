//! Full-path byte order. A depth-first walk of sorted names is not this order:
//! `-` is 0x2D and `/` is 0x2F, so the file `a-b` sorts before `a/b`.

/// One name in a directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntryName {
    /// File or directory name. Not a path.
    pub name: String,
    /// True for a directory.
    pub is_dir: bool,
}

/// Sort key: the relative path, with `/` appended to directories.
pub fn sort_key(parent: &str, entry: &DirEntryName) -> Vec<u8> {
    let mut key = Vec::new();
    if !parent.is_empty() {
        key.extend_from_slice(parent.as_bytes());
        key.push(b'/');
    }
    key.extend_from_slice(entry.name.as_bytes());
    if entry.is_dir {
        key.push(b'/');
    }
    key
}

/// Walk `read(dir)` in full-path byte order, after `cursor`, up to `limit`.
///
/// `cursor` is a relative path (no trailing slash). A directory whose sort key
/// is at or below the cursor is skipped unless the cursor is inside it.
/// Each call starts at the root. `walk_page` keeps the directory stack when
/// the next cursor is the path this page last emitted.
#[allow(dead_code)]
pub fn walk_names<F>(
    mut read: F,
    cursor: Option<&[u8]>,
    limit: usize,
    max_depth: usize,
) -> Result<Vec<String>, String>
where
    F: FnMut(&str) -> Result<Vec<DirEntryName>, String>,
{
    let (paths, _) = walk_page(&mut read, &mut |_| Ok(true), cursor, limit, max_depth, None)?;
    Ok(paths)
}

#[derive(Clone)]
struct Frame {
    rel: String,
    entries: Vec<DirEntryName>,
    index: usize,
    depth: usize,
}

/// Directory stack from the previous page. Used only when the next cursor is
/// `last`. Any other cursor, including a restart, reads from the root again.
#[derive(Clone)]
pub(crate) struct WalkResume {
    stack: Vec<Frame>,
    last: Vec<u8>,
}

/// One page of a walk. When `held` was produced for this `cursor`,
/// directories already on the stack are not read again. `keep` is called
/// before a file is emitted; `Ok(false)` skips it and the walk continues.
pub(crate) fn walk_page<F, G>(
    read: &mut F,
    keep: &mut G,
    cursor: Option<&[u8]>,
    limit: usize,
    max_depth: usize,
    held: Option<WalkResume>,
) -> Result<(Vec<String>, Option<WalkResume>), String>
where
    F: FnMut(&str) -> Result<Vec<DirEntryName>, String>,
    G: FnMut(&str) -> Result<bool, String>,
{
    if limit == 0 {
        return Ok((Vec::new(), None));
    }
    let mut stack = if let Some(held) = held.filter(|held| cursor == Some(held.last.as_slice())) {
        held.stack
    } else {
        let mut root = read("")?;
        root.sort_by_key(|entry| sort_key("", entry));
        vec![Frame {
            rel: String::new(),
            entries: root,
            index: 0,
            depth: 0,
        }]
    };
    let mut out = Vec::new();
    while let Some(frame) = stack.last_mut() {
        if frame.index >= frame.entries.len() {
            stack.pop();
            continue;
        }
        let entry = frame.entries[frame.index].clone();
        let parent = frame.rel.clone();
        let depth = frame.depth;
        frame.index += 1;
        let rel = if parent.is_empty() {
            entry.name.clone()
        } else {
            format!("{parent}/{}", entry.name)
        };
        if entry.is_dir {
            let inside = cursor.is_some_and(|cursor| {
                cursor.starts_with(rel.as_bytes()) && cursor.get(rel.len()) == Some(&b'/')
            });
            let key = sort_key(&parent, &entry);
            let after = cursor.is_none_or(|cursor| key.as_slice() > cursor);
            if inside || after {
                if depth + 1 > max_depth {
                    return Err(format!("directory depth exceeds {max_depth}"));
                }
                let mut children = read(&rel)?;
                children.sort_by_key(|entry| sort_key(&rel, entry));
                stack.push(Frame {
                    rel,
                    entries: children,
                    index: 0,
                    depth: depth + 1,
                });
            }
        } else if cursor.is_none_or(|cursor| rel.as_bytes() > cursor) && keep(&rel)? {
            out.push(rel);
            if out.len() >= limit {
                break;
            }
        }
    }
    let resume = if out.len() >= limit {
        out.last().map(|last| WalkResume {
            stack,
            last: last.as_bytes().to_vec(),
        })
    } else {
        None
    };
    Ok((out, resume))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn tree() -> HashMap<&'static str, Vec<DirEntryName>> {
        let mut map = HashMap::new();
        map.insert(
            "",
            vec![
                DirEntryName {
                    name: "a".into(),
                    is_dir: true,
                },
                DirEntryName {
                    name: "a-b".into(),
                    is_dir: false,
                },
            ],
        );
        map.insert(
            "a",
            vec![DirEntryName {
                name: "b".into(),
                is_dir: false,
            }],
        );
        map
    }

    #[test]
    fn file_a_dash_b_sorts_before_a_slash_b() {
        let names = walk_names(
            |dir| {
                tree()
                    .get(dir)
                    .cloned()
                    .ok_or_else(|| format!("missing {dir}"))
            },
            None,
            10,
            8,
        )
        .unwrap();
        assert_eq!(names, vec!["a-b".to_string(), "a/b".to_string()]);
    }

    #[test]
    fn resume_skips_the_sibling_and_enters_the_directory() {
        let read = |dir: &str| {
            tree()
                .get(dir)
                .cloned()
                .ok_or_else(|| format!("missing {dir}"))
        };
        let after_file = walk_names(&read, Some(b"a-b"), 10, 8).unwrap();
        assert_eq!(after_file, vec!["a/b".to_string()]);
        let after_nested = walk_names(&read, Some(b"a/b"), 10, 8).unwrap();
        assert!(after_nested.is_empty());
    }

    #[test]
    fn a_continued_page_does_not_reread_the_directory() {
        let files = vec![
            DirEntryName {
                name: "a".into(),
                is_dir: false,
            },
            DirEntryName {
                name: "b".into(),
                is_dir: false,
            },
            DirEntryName {
                name: "c".into(),
                is_dir: false,
            },
            DirEntryName {
                name: "d".into(),
                is_dir: false,
            },
        ];
        let reads = std::cell::Cell::new(0usize);
        let mut read = |dir: &str| {
            reads.set(reads.get() + 1);
            assert_eq!(dir, "");
            Ok(files.clone())
        };
        let (first, resume) = walk_page(&mut read, &mut |_| Ok(true), None, 2, 8, None).unwrap();
        assert_eq!(first, vec!["a".to_string(), "b".to_string()]);
        assert_eq!(reads.get(), 1);
        let (second, resume) =
            walk_page(&mut read, &mut |_| Ok(true), Some(b"b"), 2, 8, resume).unwrap();
        assert_eq!(second, vec!["c".to_string(), "d".to_string()]);
        assert_eq!(reads.get(), 1, "the next page reused the directory stack");
        let _ = resume;
        let mut restart = |dir: &str| {
            reads.set(reads.get() + 1);
            assert_eq!(dir, "");
            Ok(files.clone())
        };
        let (again, _) =
            walk_page(&mut restart, &mut |_| Ok(true), Some(b"b"), 2, 8, None).unwrap();
        assert_eq!(again, vec!["c".to_string(), "d".to_string()]);
        assert_eq!(reads.get(), 2, "a restart reads the root again");
    }
}
