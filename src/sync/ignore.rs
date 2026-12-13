//! Ignore patterns for local scanning — mirrors `PSYNC_IGNORE_PATTERNS_DEFAULT`
//! and `PSYNC_IGNORE_PATHS_DEFAULT` from `psettings.h`.

/// Default ignore patterns (fnmatch-style, `;`-separated, matched on basename).
pub const DEFAULT_PATTERNS: &str = ".DS_Store;.DS_Store?;.AppleDouble;._*;\
.Spotlight-V100;.DocumentRevisions-V100;.TemporaryItems;.Trashes;.fseventsd;\
.~lock.*;ehThumbs.db;Thumbs.db;hiberfil.sys;pagefile.sys;$RECYCLE.BIN;*.part;.pcloud;";

/// Default ignored absolute path prefixes.
pub const DEFAULT_PATHS: &str = "/Applications;/Library;/private;/System;/bin;/dev;/etc;/net;/sbin;/usr;/Developer;";

/// Compiled ignore rules.
#[derive(Clone, Default)]
pub struct IgnoreRules {
    patterns: Vec<String>,
    paths: Vec<String>,
}

impl IgnoreRules {
    pub fn defaults() -> Self {
        Self {
            patterns: DEFAULT_PATTERNS.split(';').map(|s| s.to_string()).filter(|s| !s.is_empty()).collect(),
            paths: DEFAULT_PATHS.split(';').map(|s| s.to_string()).filter(|s| !s.is_empty()).collect(),
        }
    }

    pub fn from_settings(patterns: &str, paths: &str) -> Self {
        Self {
            patterns: patterns.split(';').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect(),
            paths: paths.split(';').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect(),
        }
    }

    /// Should `name` (basename) be ignored?
    pub fn ignores_name(&self, name: &str) -> bool {
        self.patterns.iter().any(|p| glob_match(p, name))
    }

    /// Should `path` be ignored based on absolute-path prefixes?
    pub fn ignores_path(&self, path: &std::path::Path) -> bool {
        let s = path.to_string_lossy();
        self.paths.iter().any(|p| s.starts_with(p.as_str()))
    }

    /// Combined check for a full path: basename patterns + path prefixes.
    pub fn ignores(&self, path: &std::path::Path) -> bool {
        if self.ignores_path(path) {
            return true;
        }
        path.file_name()
            .map(|n| self.ignores_name(&n.to_string_lossy()))
            .unwrap_or(false)
    }
}

/// Minimal glob matcher supporting `*`, `?`, and `[...]`.
/// Matches the entire string (like fnmatch without FNM_PATHNAME concerns
/// since we only match basenames).
pub fn glob_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    glob_rec(&p, 0, &t, 0)
}

fn glob_rec(p: &[char], mut pi: usize, t: &[char], mut ti: usize) -> bool {
    while pi < p.len() {
        match p[pi] {
            '*' => {
                // Collapse consecutive stars.
                while pi < p.len() && p[pi] == '*' {
                    pi += 1;
                }
                if pi == p.len() {
                    return true;
                }
                // Try matching rest at every position.
                for k in ti..=t.len() {
                    if glob_rec(p, pi, t, k) {
                        return true;
                    }
                }
                return false;
            }
            '?' => {
                if ti >= t.len() {
                    return false;
                }
                pi += 1;
                ti += 1;
            }
            '[' => {
                if ti >= t.len() {
                    return false;
                }
                // Find closing bracket.
                let mut j = pi + 1;
                let negate = j < p.len() && (p[j] == '!' || p[j] == '^');
                if negate {
                    j += 1;
                }
                let mut matched = false;
                let mut prev: Option<char> = None;
                let mut first = true;
                while j < p.len() && (p[j] != ']' || first) {
                    first = false;
                    if p[j] == '-' && prev.is_some() && j + 1 < p.len() && p[j + 1] != ']' {
                        let lo = prev.unwrap();
                        let hi = p[j + 1];
                        if t[ti] >= lo && t[ti] <= hi {
                            matched = true;
                        }
                        prev = None;
                        j += 2;
                    } else {
                        if t[ti] == p[j] {
                            matched = true;
                        }
                        prev = Some(p[j]);
                        j += 1;
                    }
                }
                if j >= p.len() {
                    return false; // unterminated [
                }
                if matched == negate {
                    return false;
                }
                pi = j + 1;
                ti += 1;
            }
            '\\' if pi + 1 < p.len() => {
                if ti >= t.len() || t[ti] != p[pi + 1] {
                    return false;
                }
                pi += 2;
                ti += 1;
            }
            c => {
                if ti >= t.len() || t[ti] != c {
                    return false;
                }
                pi += 1;
                ti += 1;
            }
        }
    }
    ti == t.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_basics() {
        assert!(glob_match("*.part", "file.part"));
        assert!(glob_match("._*", "._foo"));
        assert!(glob_match(".DS_Store?", ".DS_StoreX"));
        assert!(!glob_match("*.part", "file.partial"));
        assert!(glob_match("a*b*c", "aXbYc"));
        assert!(glob_match("Thumbs.db", "Thumbs.db"));
        assert!(glob_match("[abc].txt", "b.txt"));
        assert!(!glob_match("[abc].txt", "d.txt"));
    }

    #[test]
    fn defaults() {
        let r = IgnoreRules::defaults();
        assert!(r.ignores_name(".DS_Store"));
        assert!(r.ignores_name("._abc"));
        assert!(r.ignores_name("foo.part"));
        assert!(!r.ignores_name("foo.txt"));
        assert!(r.ignores_path(std::path::Path::new("/usr/bin/x")));
        assert!(!r.ignores_path(std::path::Path::new("/home/u/x")));
    }
}
