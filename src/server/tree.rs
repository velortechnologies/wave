use anyhow::{Result, ensure};
use std::collections::{BTreeMap, BTreeSet};
pub fn normalize(s: &str, filter: bool) -> Result<String> {
    ensure!(s.len() <= 65535 && !s.contains('\0'), "invalid name");
    let mut out = String::new();
    for p in s.split('/').filter(|v| !v.is_empty()) {
        ensure!(
            !p.contains(['+', '#']) || filter && matches!(p, "+" | "#"),
            "invalid wildcard"
        );
        if !out.is_empty() {
            out.push('/');
        }
        out.push_str(p);
    }
    ensure!(!out.is_empty(), "empty topic");
    if s.ends_with('/') {
        out.push('/');
    }
    ensure!(!out.contains("#/"), "nonterminal #");
    Ok(out)
}
pub fn covers(f: &str, t: &str) -> bool {
    if t.starts_with('$') && f.starts_with(['#', '+']) {
        return false;
    }
    let mut v = t.split('/');
    for p in f.split('/') {
        if p == "#" {
            return true;
        }
        let Some(s) = v.next() else { return false };
        if s == "#" || p != "+" && p != s {
            return false;
        }
    }
    v.next().is_none()
}
#[derive(Default)]
pub struct Tree {
    branches: BTreeMap<String, Tree>,
    members: BTreeSet<usize>,
}
impl Tree {
    pub fn edit(&mut self, f: &str, id: usize, add: bool) {
        self.change(f.split('/'), id, add);
    }
    fn change(&mut self, mut v: std::str::Split<'_, char>, id: usize, add: bool) {
        if let Some(p) = v.next() {
            if add {
                self.branches
                    .entry(p.into())
                    .or_default()
                    .change(v, id, true);
            } else if let Some(b) = self.branches.get_mut(p) {
                b.change(v, id, false);
                if b.members.is_empty() && b.branches.is_empty() {
                    self.branches.remove(p);
                }
            }
        } else if add {
            self.members.insert(id);
        } else {
            self.members.remove(&id);
        }
    }
    pub fn find(&self, t: &str) -> BTreeSet<usize> {
        let mut out = BTreeSet::new();
        self.walk(t.split('/'), !t.starts_with('$'), &mut out);
        out
    }
    fn walk(&self, mut v: std::str::Split<'_, char>, wild: bool, o: &mut BTreeSet<usize>) {
        if wild && let Some(b) = self.branches.get("#") {
            o.extend(&b.members);
        }
        if let Some(p) = v.next() {
            if let Some(b) = self.branches.get(p) {
                b.walk(v.clone(), true, o);
            }
            if wild && let Some(b) = self.branches.get("+") {
                b.walk(v, true, o);
            }
        } else {
            o.extend(&self.members);
        }
    }
}
#[test]
fn masks() {
    let mut t = Tree::default();
    for (i, f) in ["a/#", "a/+", "#", "$SYS/#", "a/b"].iter().enumerate() {
        t.edit(f, i, true);
    }
    assert_eq!(normalize("/a//b", false).unwrap(), "a/b");
    assert_eq!(t.find("a/"), BTreeSet::from([0, 1, 2]));
    assert_eq!(t.find("a"), BTreeSet::from([0, 2]));
    assert_eq!(t.find("$SYS/x"), BTreeSet::from([3]));
    assert!(!covers("a/+", "a/#"));
    t.edit("a/#", 0, false);
    assert_eq!(t.find("a/b"), BTreeSet::from([1, 2, 4]));
}
