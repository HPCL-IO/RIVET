use super::*;
use serde_json_path::JsonPath;

pub(super) struct Path {
    pub modern: bool,
    segments: Vec<(String, JsonPath)>,
}

impl Path {
    pub fn parse(raw: &[u8]) -> Result<Self> {
        let text = std::str::from_utf8(raw).map_err(|_| BAD_PATH)?;
        if text.len() > 8192 {
            return Err(BAD_PATH);
        }
        let modern = text.starts_with('$');
        let normalized = if modern {
            text[1..].to_owned()
        } else if text == "." {
            String::new()
        } else if text.starts_with(['.', '[']) {
            text.to_owned()
        } else {
            format!(".{text}")
        };
        let bytes = normalized.as_bytes();
        let mut pos = 0;
        let mut segments = Vec::new();
        while pos < bytes.len() {
            if segments.len() >= 128 {
                return Err(BAD_PATH);
            }
            let start = pos;
            if bytes[pos] == b'.' {
                pos += 1;
                if bytes.get(pos) == Some(&b'.') {
                    pos += 1;
                }
                if bytes.get(pos) != Some(&b'[') {
                    while pos < bytes.len() && !matches!(bytes[pos], b'.' | b'[') {
                        pos += 1;
                    }
                }
            }
            if pos == start || normalized[start..pos].ends_with('.') {
                if bytes.get(pos) != Some(&b'[') {
                    return Err(BAD_PATH);
                }
                let mut depth = 1usize;
                let mut quote = None;
                pos += 1;
                while pos < bytes.len() && depth > 0 {
                    let ch = bytes[pos];
                    pos += 1;
                    if let Some(q) = quote {
                        if ch == b'\\' {
                            pos = (pos + 1).min(bytes.len());
                        } else if ch == q {
                            quote = None;
                        }
                    } else {
                        match ch {
                            b'"' | b'\'' => quote = Some(ch),
                            b'[' | b'(' => {
                                depth += 1;
                                if depth > 32 {
                                    return Err(BAD_PATH);
                                }
                            }
                            b']' | b')' => depth -= 1,
                            _ => {}
                        }
                    }
                }
                if depth != 0 {
                    return Err(BAD_PATH);
                }
            }
            let segment = &normalized[start..pos];
            if let Some(slice) = segment.strip_prefix('[').and_then(|s| s.strip_suffix(']'))
                && let Some(step) = slice
                    .split(':')
                    .nth(2)
                    .and_then(|s| s.trim().parse::<i64>().ok())
                && step <= 0
            {
                return Err(BAD_PATH);
            }
            let path = JsonPath::parse(&format!("${segment}")).map_err(|_| BAD_PATH)?;
            segments.push((segment.to_string(), path));
        }
        Ok(Self { modern, segments })
    }
    pub fn root(&self) -> bool {
        self.segments.is_empty()
    }
    pub fn locations(&self, doc: &Value) -> Result<Vec<String>> {
        self.run(doc, self.segments.len())
    }
    fn run(&self, doc: &Value, n: usize) -> Result<Vec<String>> {
        let mut current = vec![String::new()];
        let mut work = 0usize;
        for (source, segment) in self.segments.iter().take(n) {
            let mut next = Vec::new();
            for parent in current {
                let Some(value) = doc.pointer(&parent) else {
                    continue;
                };
                let qualified;
                let (base, nodes) = if source.contains('$') && !parent.is_empty() {
                    let mut path = String::from("$");
                    let mut container = doc;
                    for token in parent[1..].split('/') {
                        let name = token.replace("~1", "/").replace("~0", "~");
                        if let Some(a) = container.as_array() {
                            let i = name.parse::<usize>().map_err(|_| BAD_PATH)?;
                            path.push_str(&format!("[{i}]"));
                            container = a.get(i).ok_or(BAD_PATH)?;
                        } else {
                            path.push_str(&format!(
                                "[{}]",
                                serde_json::to_string(&name).map_err(|_| BAD_PATH)?
                            ));
                            container = container.get(&name).ok_or(BAD_PATH)?;
                        }
                    }
                    path.push_str(source);
                    qualified = JsonPath::parse(&path).map_err(|_| BAD_PATH)?;
                    ("", qualified.query_located(doc))
                } else {
                    (parent.as_str(), segment.query_located(value))
                };
                for node in nodes {
                    work += 1;
                    if work > 262144 {
                        return Err("ERR JSONPath evaluation limit exceeded");
                    }
                    next.push(format!("{base}{}", node.location().to_json_pointer()));
                }
            }
            current = next;
        }
        Ok(current)
    }
    pub fn new_field(&self, doc: &Value) -> Result<Option<(String, String)>> {
        if self.segments.is_empty() {
            return Ok(None);
        }
        let mut last = None;
        for (text, _) in &self.segments {
            if let Some(key) = text.strip_prefix('.')
                && !key.starts_with('.')
                && key != "*"
            {
                last = Some(key.to_owned());
            } else if text.starts_with("[\"") && text.ends_with("\"]") {
                last = Some(
                    serde_json::from_str::<String>(&text[1..text.len() - 1])
                        .map_err(|_| BAD_PATH)?,
                );
            } else if text.starts_with("['")
                && text.ends_with("']")
                && !text[2..text.len() - 2].contains("','")
            {
                last = Some(
                    text[2..text.len() - 2]
                        .replace("\\'", "'")
                        .replace("\\\\", "\\"),
                );
            } else if text.starts_with('[')
                && text.ends_with(']')
                && text[1..text.len() - 1].parse::<i64>().is_ok()
            {
                last = None;
            } else {
                return Err("ERR new objects must be created at a static path");
            }
        }
        let name = last.ok_or("ERR array index is out of range")?;
        Ok(self
            .run(doc, self.segments.len() - 1)?
            .into_iter()
            .next()
            .map(|pointer| (pointer, name)))
    }
}

pub(super) fn split(pointer: &str) -> Option<(&str, String)> {
    let (parent, name) = pointer.rsplit_once('/')?;
    Some((parent, name.replace("~1", "/").replace("~0", "~")))
}
