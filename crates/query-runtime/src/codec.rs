use std::sync::Arc;

use datafusion::{
    arrow::datatypes::SchemaRef,
    catalog::TableProvider,
    common::{plan_err, DataFusionError, Result, TableReference},
    datasource::file_format::FileFormatFactory,
    execution::TaskContext,
    logical_expr::{Extension, LogicalPlan, ScalarUDF},
    physical_plan::ExecutionPlan,
};
use datafusion_proto::{
    logical_plan::LogicalExtensionCodec, physical_plan::PhysicalExtensionCodec,
};

use crate::{ConnectorCodec, ExecutionExtensions};

const MAGIC: &[u8] = b"erica-connector-v1\0";
const MAX_PAYLOAD: usize = 1024 * 1024;

impl ExecutionExtensions {
    fn encode_connector(
        &self,
        buf: &mut Vec<u8>,
        mut encode: impl FnMut(&dyn ConnectorCodec) -> Result<Option<Vec<u8>>>,
    ) -> Result<bool> {
        let mut found = None;
        for (name, codec) in self.codecs() {
            if let Some(payload) = encode(codec.as_ref())? {
                if payload.len() > MAX_PAYLOAD || found.is_some() {
                    return plan_err!("Oversized or ambiguous connector payload");
                }
                found = Some((name, payload));
            }
        }
        if let Some((name, payload)) = found {
            buf.extend_from_slice(MAGIC);
            buf.extend_from_slice(name.as_bytes());
            buf.push(0);
            buf.extend_from_slice(&payload);
            return Ok(true);
        }
        Ok(false)
    }

    fn decode_connector<'a>(
        &self,
        buf: &'a [u8],
    ) -> Result<Option<(&dyn ConnectorCodec, &'a [u8])>> {
        let Some(bytes) = buf.strip_prefix(MAGIC) else {
            return Ok(None);
        };
        let Some(sep) = bytes.iter().take(64).position(|byte| *byte == 0) else {
            return plan_err!("Invalid connector identifier");
        };
        let (name, payload) = (&bytes[..sep], &bytes[sep + 1..]);
        if payload.len() > MAX_PAYLOAD {
            return plan_err!("Oversized connector payload");
        }
        let codec = std::str::from_utf8(name)
            .ok()
            .and_then(|name| self.codecs().get(name))
            .ok_or_else(|| {
                DataFusionError::Plan("Required connector codec is not installed".into())
            })?;
        Ok(Some((codec.as_ref(), payload)))
    }
}

#[derive(Debug)]
pub(crate) struct LogicalCodec(pub ExecutionExtensions, pub Arc<dyn LogicalExtensionCodec>);

impl LogicalExtensionCodec for LogicalCodec {
    fn try_encode_table_provider(
        &self,
        name: &TableReference,
        table: Arc<dyn TableProvider>,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        let mut builtin = Vec::new();
        match self
            .1
            .try_encode_table_provider(name, table.clone(), &mut builtin)
        {
            Ok(()) => {
                buf.extend(builtin);
                Ok(())
            }
            Err(error)
                if !self
                    .0
                    .encode_connector(buf, |c| c.encode_table(name, table.as_ref()))? =>
            {
                Err(error)
            }
            Err(_) => Ok(()),
        }
    }

    fn try_decode_table_provider(
        &self,
        buf: &[u8],
        name: &TableReference,
        schema: SchemaRef,
        ctx: &TaskContext,
    ) -> Result<Arc<dyn TableProvider>> {
        if let Some((codec, payload)) = self.0.decode_connector(buf)? {
            let table = codec.decode_table(payload, name, schema.clone(), ctx)?;
            if table.schema() != schema {
                return plan_err!("Connector table schema mismatch");
            }
            Ok(table)
        } else {
            self.1.try_decode_table_provider(buf, name, schema, ctx)
        }
    }

    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[LogicalPlan],
        ctx: &TaskContext,
    ) -> Result<Extension> {
        self.1.try_decode(buf, inputs, ctx)
    }

    fn try_encode(&self, node: &Extension, buf: &mut Vec<u8>) -> Result<()> {
        self.1.try_encode(node, buf)
    }

    fn try_encode_file_format(
        &self,
        buf: &mut Vec<u8>,
        format: Arc<dyn FileFormatFactory>,
    ) -> Result<()> {
        self.1.try_encode_file_format(buf, format)
    }

    fn try_decode_file_format(
        &self,
        buf: &[u8],
        ctx: &TaskContext,
    ) -> Result<Arc<dyn FileFormatFactory>> {
        self.1.try_decode_file_format(buf, ctx)
    }

    fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
        self.1.try_encode_udf(node, buf)
    }

    fn try_decode_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        self.1.try_decode_udf(name, buf)
    }
}

#[derive(Debug)]
pub(crate) struct PhysicalCodec(pub ExecutionExtensions, pub Arc<dyn PhysicalExtensionCodec>);

impl PhysicalExtensionCodec for PhysicalCodec {
    fn try_encode(&self, plan: Arc<dyn ExecutionPlan>, buf: &mut Vec<u8>) -> Result<()> {
        let mut builtin = Vec::new();
        match self.1.try_encode(plan.clone(), &mut builtin) {
            Ok(()) => {
                buf.extend(builtin);
                Ok(())
            }
            Err(error)
                if !self
                    .0
                    .encode_connector(buf, |c| c.encode_scan(plan.as_ref()))? =>
            {
                Err(error)
            }
            Err(_) => Ok(()),
        }
    }

    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if let Some((codec, payload)) = self.0.decode_connector(buf)? {
            codec.decode_scan(payload, inputs, ctx)
        } else {
            self.1.try_decode(buf, inputs, ctx)
        }
    }

    fn try_encode_udf(&self, node: &ScalarUDF, buf: &mut Vec<u8>) -> Result<()> {
        self.1.try_encode_udf(node, buf)
    }

    fn try_decode_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<ScalarUDF>> {
        self.1.try_decode_udf(name, buf)
    }
}
