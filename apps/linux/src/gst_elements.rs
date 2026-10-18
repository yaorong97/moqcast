//! GStreamer element creation shared by capture and playback.

use anyhow::{bail, Context, Result};
use gstreamer as gst;
use gstreamer::prelude::*;
use std::collections::BTreeMap;

use crate::config::ElementNodeConfig;

pub fn build_node_element(config: &ElementNodeConfig, name: &str) -> Result<gst::Element> {
    let element = element(&config.factory, name)?;
    apply_element_properties(&element, &config.properties)
        .with_context(|| format!("apply properties to {}", config.factory))?;
    Ok(element)
}

pub fn apply_element_properties(
    element: &gst::Element,
    properties: &BTreeMap<String, toml::Value>,
) -> Result<()> {
    for (key, value) in properties {
        let rendered =
            property_value_as_string(value).with_context(|| format!("render property {key}"))?;
        element.set_property_from_str(key, &rendered);
    }
    Ok(())
}

fn property_value_as_string(value: &toml::Value) -> Result<String> {
    match value {
        toml::Value::String(value) => Ok(value.clone()),
        toml::Value::Integer(value) => Ok(value.to_string()),
        toml::Value::Float(value) => Ok(value.to_string()),
        toml::Value::Boolean(value) => Ok(value.to_string()),
        toml::Value::Datetime(value) => Ok(value.to_string()),
        toml::Value::Array(_) | toml::Value::Table(_) => {
            bail!("nested arrays/tables are not supported in GStreamer property maps")
        }
    }
}

pub fn element(factory: &str, name: &str) -> Result<gst::Element> {
    gst::ElementFactory::make(factory)
        .name(name)
        .build()
        .with_context(|| format!("create GStreamer {factory} element"))
}
