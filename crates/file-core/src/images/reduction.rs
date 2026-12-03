use crate::{
    config::ProcessingPolicy,
    error::ApiError,
    state::{AppState, UploadAdmission},
};
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader, Limits};
#[cfg(feature = "image-inprocess")]
use processor_contract::ProcessingError;
#[cfg(feature = "image-inprocess")]
use processor_contract::ProcessingOutput;
use processor_contract::{ProcessingLimits, ProcessingRequest};
use serde_json::Value;
use std::io::Cursor;
#[cfg(feature = "image-inprocess")]
use std::time::Instant;

pub(crate) fn supported_format(format: image::ImageFormat) -> bool {
    matches!(
        format,
        ImageFormat::Jpeg
            | ImageFormat::Png
            | ImageFormat::WebP
            | ImageFormat::Gif
            | ImageFormat::Bmp
            | ImageFormat::Tiff
    )
}

pub(crate) fn declared_mime_is_acceptable(
    declared_mime: Option<&str>,
    format: image::ImageFormat,
) -> bool {
    let Some(declared_mime) = declared_mime else {
        return true;
    };
    let mime = declared_mime
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    if mime == "application/octet-stream" {
        return true;
    }
    match format {
        ImageFormat::Jpeg => mime == "image/jpeg" || mime == "image/jpg",
        ImageFormat::Png => mime == "image/png",
        ImageFormat::WebP => mime == "image/webp",
        ImageFormat::Gif => mime == "image/gif",
        ImageFormat::Bmp => mime == "image/bmp" || mime == "image/x-ms-bmp",
        ImageFormat::Tiff => mime == "image/tiff",
        _ => false,
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ImageInspection {
    pub format: String,
    pub width: u32,
    pub height: u32,
    pub animated: bool,
}

/// Image-specific metadata validation stays in the image capability adapter,
/// outside the shared processor contract and generic worker protocol.
pub(crate) fn webp_dimensions(metadata: &Value) -> Option<(u32, u32)> {
    if metadata.get("format")?.as_str()? != "webp" {
        return None;
    }
    let width = u32::try_from(metadata.get("width")?.as_u64()?).ok()?;
    let height = u32::try_from(metadata.get("height")?.as_u64()?).ok()?;
    (width > 0 && height > 0).then_some((width, height))
}

pub(crate) fn image_output_matches_policy(
    media_type: &str,
    metadata: &Value,
    output_size_bytes: u64,
    max_output_bytes: usize,
    width_limit: u32,
    height_limit: u32,
) -> bool {
    let Some((width, height)) = webp_dimensions(metadata) else {
        return false;
    };
    media_type == "image/webp"
        && width <= width_limit
        && height <= height_limit
        && output_size_bytes > 0
        && output_size_bytes <= max_output_bytes as u64
}

pub(crate) fn inspect_image_with_limits(
    source: &[u8],
    max_image_dimension: u32,
    max_decode_allocation_bytes: u64,
) -> Result<ImageInspection, String> {
    let format = image::guess_format(source).map_err(|error| error.to_string())?;
    if !supported_format(format) {
        return Err(format!("Unsupported image format: {format:?}"));
    }
    let animated = if format == ImageFormat::WebP {
        image::codecs::webp::WebPDecoder::new(Cursor::new(source))
            .map_err(|error| error.to_string())?
            .has_animation()
    } else {
        false
    };
    let mut reader = ImageReader::with_format(Cursor::new(source), format);
    let mut limits = Limits::default();
    limits.max_image_width = Some(max_image_dimension);
    limits.max_image_height = Some(max_image_dimension);
    limits.max_alloc = Some(max_decode_allocation_bytes);
    reader.limits(limits);
    let mut decoder = reader.into_decoder().map_err(|error| error.to_string())?;
    let orientation = decoder.orientation().map_err(|error| error.to_string())?;
    let mut image = DynamicImage::from_decoder(decoder).map_err(|error| error.to_string())?;
    image.apply_orientation(orientation);
    let format = match format {
        ImageFormat::Jpeg => "jpeg",
        ImageFormat::Png => "png",
        ImageFormat::WebP => "webp",
        ImageFormat::Gif => "gif",
        ImageFormat::Bmp => "bmp",
        ImageFormat::Tiff => "tiff",
        _ => "unsupported",
    };
    Ok(ImageInspection {
        format: format.to_string(),
        width: image.width(),
        height: image.height(),
        animated,
    })
}

pub(crate) enum ReducedImage {
    #[cfg(feature = "image-inprocess")]
    Local(ProcessingOutput),
    #[cfg(feature = "workers")]
    Worker(crate::worker_dispatch::RemoteProcessingOutput),
}

pub(crate) enum DurableImageOutput {
    #[cfg(feature = "image-inprocess")]
    Local(ProcessingOutput),
    #[cfg(feature = "workers")]
    Worker(crate::worker_dispatch::RemoteProcessingOutput),
}

pub(crate) struct DurableJobContext<'a> {
    pub job_id: &'a str,
    pub generation: u64,
    pub output_stage_key: &'a str,
}

pub(crate) async fn reduce_to_webp(
    state: &AppState,
    incoming: super::model::IncomingImage,
    admission: UploadAdmission,
    policy: &ProcessingPolicy,
    job: DurableJobContext<'_>,
) -> Result<ReducedImage, ApiError> {
    let reduced = reduce(state, incoming, admission, policy, &job).await?;
    match reduced {
        #[cfg(feature = "workers")]
        ReducedImage::Worker(output) => Ok(ReducedImage::Worker(output)),
        #[cfg(feature = "image-inprocess")]
        ReducedImage::Local(output) => Ok(ReducedImage::Local(output)),
    }
}

pub(crate) async fn reduce_durable_image(
    state: &AppState,
    incoming: super::model::IncomingImage,
    admission: UploadAdmission,
    policy: &ProcessingPolicy,
    job: DurableJobContext<'_>,
) -> Result<DurableImageOutput, ApiError> {
    match reduce(state, incoming, admission, policy, &job).await? {
        #[cfg(feature = "workers")]
        ReducedImage::Worker(output) => Ok(DurableImageOutput::Worker(output)),
        #[cfg(feature = "image-inprocess")]
        ReducedImage::Local(output) => Ok(DurableImageOutput::Local(output)),
    }
}

async fn reduce(
    state: &AppState,
    incoming: super::model::IncomingImage,
    admission: UploadAdmission,
    policy: &ProcessingPolicy,
    job: &DurableJobContext<'_>,
) -> Result<ReducedImage, ApiError> {
    let _request = prepare_request(state, incoming, policy);

    #[cfg(feature = "workers")]
    match state
        .worker_dispatcher
        .dispatch_image(
            job.job_id,
            job.generation,
            job.output_stage_key,
            _request.clone(),
        )
        .await
    {
        Ok(Some(output)) => return Ok(ReducedImage::Worker(output)),
        Ok(None) => {}
        Err(error) if error.retryable => {
            return Err(ApiError::ServiceUnavailable(error.message));
        }
        Err(error) => return Err(ApiError::UnprocessableEntity(error.message)),
    }

    #[cfg(not(feature = "workers"))]
    let _ = (job.job_id, job.generation, job.output_stage_key);

    #[cfg(feature = "image-inprocess")]
    {
        let output = run_local(state, _request, admission, policy).await?;
        Ok(ReducedImage::Local(output))
    }

    #[cfg(not(feature = "image-inprocess"))]
    {
        let _ = admission;
        Err(ApiError::ServiceUnavailable(
            "No image worker is available and this Core was built without in-process image processing".into(),
        ))
    }
}

fn prepare_request(
    state: &AppState,
    incoming: super::model::IncomingImage,
    policy: &ProcessingPolicy,
) -> ProcessingRequest {
    ProcessingRequest {
        source: incoming.bytes,
        declared_media_type: incoming.mime,
        limits: ProcessingLimits {
            max_output_bytes: Some(policy.max_output_bytes as u64),
        },
        options: serde_json::json!({
            "output_width": policy.output_width,
            "output_height": policy.output_height,
            "max_decode_dimension": state.max_decode_dimension,
            "max_decode_allocation_bytes": state.max_decode_allocation_bytes,
        }),
        queue_wait_us: 0,
    }
}

#[cfg(feature = "image-inprocess")]
async fn run_local(
    state: &AppState,
    mut request: ProcessingRequest,
    admission: UploadAdmission,
    policy: &ProcessingPolicy,
) -> Result<ProcessingOutput, ApiError> {
    let queue_started = Instant::now();
    let memory_permit = state
        .admit_image_processing(policy.output_width, policy.output_height)
        .await?;
    let permit = state
        .image_jobs
        .clone()
        .acquire_owned()
        .await
        .map_err(|error| {
            ApiError::Internal(format!("Image processing semaphore closed: {error}"))
        })?;
    request.queue_wait_us = queue_started.elapsed().as_micros() as u64;
    let processor = state.image_processor.clone();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _memory_permit = memory_permit;
        let _admission = admission;
        processor.process(request)
    })
    .await
    .map_err(|error| ApiError::Internal(format!("Image processing task failed: {error}")))?
    .map_err(map_processing_error)
}

#[cfg(feature = "image-inprocess")]
fn map_processing_error(error: ProcessingError) -> ApiError {
    match error {
        ProcessingError::UnsupportedMediaType(message) => ApiError::UnsupportedMediaType(message),
        ProcessingError::InvalidInput(message) => ApiError::UnprocessableEntity(message),
        ProcessingError::Failed(message) => ApiError::Internal(message),
    }
}
