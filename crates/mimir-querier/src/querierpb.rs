//! Ported from github.com/grafana/mimir/pkg/querier/querierpb/annotations.go and conversions.go

use mimir_storage::series::Annotations;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AnnotationsProto {
    pub infos: Vec<String>,
    pub warnings: Vec<String>,
}

impl AnnotationsProto {
    pub fn decode(&self) -> Annotations {
        let mut annotations = Annotations::new();
        for info in &self.infos {
            annotations.add(info);
        }
        for warning in &self.warnings {
            annotations.add(warning);
        }
        annotations
    }
}

pub fn encode_annotations(annotations: &Annotations) -> AnnotationsProto {
    let mut out = AnnotationsProto::default();
    for message in annotations.iter() {
        if message.starts_with("info:") {
            out.infos.push(message.to_string());
        } else {
            out.warnings.push(message.to_string());
        }
    }
    out
}
