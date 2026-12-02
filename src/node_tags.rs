//! Validation and startup arguments for tags declared on a NervixCluster.

use std::collections::BTreeMap;

use thiserror::Error;

use crate::api::NervixClusterSpec;

// These are the Nervix server's node record limits. Its --node-tags parser uses bytes for
// lengths and reserves commas as separators between assignments.
const MAX_TAG_KEY_BYTES: usize = 63;
const MAX_TAG_VALUE_BYTES: usize = 255;
const MAX_NODE_TAGS: usize = 64;

#[derive(Debug, Error)]
pub(crate) enum NodeTagsError {
    #[error("spec.nodes name {name:?} must be a Nervix node name such as node-1 or node-2")]
    NodeName { name: String },
    #[error("spec.nodes lists {name:?} more than once")]
    RepeatedNode { name: String },
    #[error("{scope} tag {key:?} {reason}")]
    Tag {
        scope: String,
        key: String,
        reason: TagRefusal,
    },
}

#[derive(Debug, Error)]
pub(crate) enum TagRefusal {
    #[error(
        "must start with a lower-case ASCII letter or digit and use only those, '.', '_' and '-'"
    )]
    KeyAlphabet,
    #[error("has a key longer than {limit} bytes")]
    KeyLength { limit: usize },
    #[error("must have a non-empty value")]
    EmptyValue,
    #[error("has a value longer than {limit} bytes")]
    ValueLength { limit: usize },
    #[error("has a value containing a comma, control character or line separator")]
    ValueCharacter,
    #[error("exceeds the limit of {limit} tags on one node")]
    TagCount { limit: usize },
}

#[derive(Debug)]
pub(crate) struct NodeTagArguments {
    pub(crate) common: String,
    /// Complete arguments for nodes whose tags differ from the common set, keyed by node number.
    pub(crate) by_number: BTreeMap<i32, String>,
}

impl NodeTagArguments {
    pub(crate) fn from_spec(spec: &NervixClusterSpec) -> Result<Self, NodeTagsError> {
        validate_tags("spec.nodeTags", &spec.node_tags)?;
        let common: BTreeMap<&str, &str> = spec
            .node_tags
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        validate_tag_count("spec.nodeTags", &common)?;
        let common_argument = argument(&common);
        let mut by_number = BTreeMap::new();
        for node in &spec.nodes {
            let number = node_number(&node.name)?;
            let scope = format!("spec.nodes[{}].tags", node.name);
            validate_tags(&scope, &node.tags)?;
            let mut tags = common.clone();
            for (key, value) in &node.tags {
                tags.insert(key.as_str(), value.as_str());
            }
            validate_tag_count(&scope, &tags)?;
            if by_number.insert(number, argument(&tags)).is_some() {
                return Err(NodeTagsError::RepeatedNode {
                    name: node.name.clone(),
                });
            }
        }
        by_number.retain(|_, tags| *tags != common_argument);
        Ok(Self {
            common: common_argument,
            by_number,
        })
    }
}

fn node_number(name: &str) -> Result<i32, NodeTagsError> {
    let refusal = || NodeTagsError::NodeName {
        name: diagnostic_key(name),
    };
    let Some(suffix) = name.strip_prefix("node-") else {
        return Err(refusal());
    };
    let number: i32 = suffix.parse().map_err(|_| refusal())?;
    if number < 1 || suffix != number.to_string() {
        return Err(refusal());
    }
    Ok(number)
}

fn validate_tags(scope: &str, tags: &BTreeMap<String, String>) -> Result<(), NodeTagsError> {
    for (key, value) in tags {
        if let Err(reason) = validate_tag(key, value) {
            return Err(NodeTagsError::Tag {
                scope: scope.to_string(),
                key: diagnostic_key(key),
                reason,
            });
        }
    }
    Ok(())
}

fn validate_tag(key: &str, value: &str) -> Result<(), TagRefusal> {
    let letter_or_digit = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    let Some(first) = key.bytes().next() else {
        return Err(TagRefusal::KeyAlphabet);
    };
    if !letter_or_digit(first)
        || !key
            .bytes()
            .all(|byte| letter_or_digit(byte) || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err(TagRefusal::KeyAlphabet);
    }
    if key.len() > MAX_TAG_KEY_BYTES {
        return Err(TagRefusal::KeyLength {
            limit: MAX_TAG_KEY_BYTES,
        });
    }
    if value.is_empty() {
        return Err(TagRefusal::EmptyValue);
    }
    if value.len() > MAX_TAG_VALUE_BYTES {
        return Err(TagRefusal::ValueLength {
            limit: MAX_TAG_VALUE_BYTES,
        });
    }
    if value.chars().any(|character| {
        character.is_control() || matches!(character, ',' | '\u{2028}' | '\u{2029}')
    }) {
        return Err(TagRefusal::ValueCharacter);
    }
    Ok(())
}

fn validate_tag_count(scope: &str, tags: &BTreeMap<&str, &str>) -> Result<(), NodeTagsError> {
    if let Some(key) = tags.keys().nth(MAX_NODE_TAGS) {
        return Err(NodeTagsError::Tag {
            scope: scope.to_string(),
            key: (*key).to_string(),
            reason: TagRefusal::TagCount {
                limit: MAX_NODE_TAGS,
            },
        });
    }
    Ok(())
}

/// Keep a malformed key or node name short enough to report in a status condition.
fn diagnostic_key(input: &str) -> String {
    let mut characters = input.chars();
    let mut key: String = characters.by_ref().take(MAX_TAG_KEY_BYTES + 1).collect();
    if characters.next().is_some() {
        key.push('…');
    }
    key
}

fn argument(tags: &BTreeMap<&str, &str>) -> String {
    tags.iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(test)]
mod tests {
    use crate::api::NodeSpec;

    use super::*;

    #[test]
    fn tag_validation_uses_the_server_alphabet_byte_limits_and_separators() {
        let longest_key = "k".repeat(63);
        let longest_value = format!("{}a", "é".repeat(127));
        assert!(validate_tag(&longest_key, &longest_value).is_ok());
        assert!(validate_tag("0.a_b-c", "active = worker").is_ok());

        for key in ["", "Upper", ".pool", "pøøl", "pool=a", "a b"] {
            assert!(matches!(
                validate_tag(key, "worker"),
                Err(TagRefusal::KeyAlphabet)
            ));
        }
        assert!(matches!(
            validate_tag(&"k".repeat(64), "worker"),
            Err(TagRefusal::KeyLength { limit: 63 })
        ));
        assert!(matches!(
            validate_tag("pool", ""),
            Err(TagRefusal::EmptyValue)
        ));
        assert!(matches!(
            validate_tag("pool", &"é".repeat(128)),
            Err(TagRefusal::ValueLength { limit: 255 })
        ));
        for value in [
            "worker,tool",
            "one\ttwo",
            "one\ntwo",
            "one\u{2028}two",
            "one\u{2029}two",
        ] {
            assert!(matches!(
                validate_tag("pool", value),
                Err(TagRefusal::ValueCharacter)
            ));
        }
    }

    #[test]
    fn the_limit_counts_merged_keys_after_overrides() {
        let mut spec: NervixClusterSpec =
            serde_yaml::from_str("image: nervix:test").expect("an image is a complete spec");
        spec.node_tags = (0..64)
            .map(|i| (format!("tag-{i:02}"), "common".into()))
            .collect();
        spec.nodes.push(NodeSpec {
            name: "node-2".into(),
            tags: BTreeMap::from([("tag-00".into(), "overridden".into())]),
        });
        let tags = NodeTagArguments::from_spec(&spec).expect("an override keeps the same count");
        assert!(tags.by_number[&2].starts_with("tag-00=overridden,"));

        spec.nodes[0].tags.insert("zz".into(), "extra".into());
        let error = NodeTagArguments::from_spec(&spec).expect_err("an extra key exceeds 64 tags");
        assert!(matches!(
            error,
            NodeTagsError::Tag { scope, key, reason: TagRefusal::TagCount { limit: 64 } }
                if scope == "spec.nodes[node-2].tags" && key == "zz"
        ));
    }

    #[test]
    fn per_node_entries_use_canonical_unique_nervix_names() {
        assert_eq!(node_number("node-2").expect("a canonical name"), 2);
        for name in [
            "nervix-0",
            "node-0",
            "node-01",
            "node-+1",
            "node--1",
            "node-2147483648",
        ] {
            assert!(matches!(
                node_number(name),
                Err(NodeTagsError::NodeName { .. })
            ));
        }
        let spec = serde_yaml::from_str(
            "image: nervix:test\nnodes:\n  - name: node-2\n    tags: {}\n  - name: node-2\n    tags: {}\n",
        )
        .expect("the Rust input permits the controller to refuse repeated names");
        assert!(matches!(
            NodeTagArguments::from_spec(&spec),
            Err(NodeTagsError::RepeatedNode { name }) if name == "node-2"
        ));
    }
}
