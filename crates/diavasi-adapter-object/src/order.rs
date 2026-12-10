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
pub fn walk_names<F>(
    mut read: F,
    cursor: Option<&[u8]>,
    limit: usize,
    max_depth: usize,
) -> Result<Vec<String>, String>
where
    F: FnMut(&str) -> Result<Vec<DirEntryName>, String>,
{
    if limit == 0 {
        return Ok(Vec::new());
    }
    struct Frame {
        rel: String,
        entries: Vec<DirEntryName>,
        index: usize,
        depth: usize,
    }
    let mut root = read("")?;
    root.sort_by_key(|entry| sort_key("", entry));
    let mut stack = vec![Frame {
        rel: String::new(),
        entries: root,
        index: 0,
        depth: 0,
    }];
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
        } else if cursor.is_none_or(|cursor| rel.as_bytes() > cursor) {
            out.push(rel);
            if out.len() >= limit {
                break;
            }
        }
    }
    Ok(out)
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
}
