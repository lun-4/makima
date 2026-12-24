//! Records over the limit of every store. A session keeps its images as they
//! arrived, and one record over the limit would block every record queued after
//! it in a remote store, or could not be read back through one, so the images
//! in it give way first.

use std::sync::Arc;

use makima_domain::id::MakimaId;
use makima_providers::{ImageSource, compress_image};
use makima_storage::StorageError;
use makima_storage::sessions::{SessionError, encode_records, journal_records};
use makima_storage::store::RecordIn;
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::warn;

/// Brings `records` down to `limit` payload bytes together by compressing
/// their largest images. One that cannot be compressed loses its data, and a
/// request carries a note in its place. Records that fit stay as they are, and
/// so do records whose text alone is over the limit.
pub(super) fn fit_images(
    session_id: MakimaId,
    records: &mut [RecordIn],
    limit: usize,
) -> Result<(), SessionError> {
    let total: usize = records.iter().map(|record| record.payload.len()).sum();
    if total <= limit {
        return Ok(());
    }
    let mut values: Vec<Value> = records
        .iter()
        .map(|record| serde_json::from_str(&record.payload))
        .collect::<Result<_, _>>()
        .map_err(StorageError::from)?;
    let mut images = Vec::new();
    for value in &mut values {
        collect_images(value, &mut images);
    }
    let sizes: Vec<usize> = images.iter().map(|(_, source)| source.data.len()).collect();
    let Some(room) = limit.checked_sub(total - sizes.iter().sum::<usize>()) else {
        return Ok(());
    };
    let share = fair_share(sizes, room);
    let mut compressed = 0;
    for (image, source) in images {
        if source.data.len() > share {
            let fitted = compress_image(&source, share)
                .unwrap_or_else(|| ImageSource::new(source.media_type, Arc::default()));
            image["media_type"] = json!(fitted.media_type);
            image["data"] = json!(fitted.data);
            compressed += 1;
        }
    }
    warn!(%session_id, total, limit, share, compressed, "compressed images the store cannot save as they are");
    let fitted = journal_records(&encode_records(&values)?)?;
    for (record, fitted) in records.iter_mut().zip(fitted) {
        *record = fitted;
    }
    Ok(())
}

fn collect_images<'a>(value: &'a mut Value, images: &mut Vec<(&'a mut Value, ImageSource)>) {
    if value.is_object()
        && let Ok(source) = ImageSource::deserialize(&*value)
    {
        images.push((value, source));
        return;
    }
    match value {
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| collect_images(item, images)),
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|field| collect_images(field, images)),
        _ => {}
    }
}

/// The size every image may have for all of them to fit in `room`. One below
/// it leaves what it does not need to the larger ones.
fn fair_share(mut sizes: Vec<usize>, mut room: usize) -> usize {
    sizes.sort_unstable();
    for (index, size) in sizes.iter().enumerate() {
        let share = room / (sizes.len() - index);
        if *size > share {
            return share;
        }
        room -= size;
    }
    usize::MAX
}

#[cfg(test)]
mod tests {
    use makima_providers::ImageMediaType;
    use makima_providers::test_util::noise_image;
    use test_case::test_case;

    use super::*;

    const BIG_SIDE: u32 = 128;
    const SMALL_SIDE: u32 = 16;
    const TEXT: &str = "a \"quoted\" caption";

    fn image(source: &ImageSource) -> Value {
        json!({ "type": "image", "source": source })
    }

    fn message(content: &[Value]) -> Value {
        json!({ "t": "msg", "d": { "role": "user", "content": content } })
    }

    fn records(values: &[Value]) -> Vec<RecordIn> {
        journal_records(&encode_records(values).unwrap()).unwrap()
    }

    fn size(records: &[RecordIn]) -> usize {
        records.iter().map(|record| record.payload.len()).sum()
    }

    fn fit(records: &mut [RecordIn], limit: usize) -> Vec<Value> {
        fit_images(MakimaId::generate(), records, limit).unwrap();
        records
            .iter()
            .map(|record| serde_json::from_str(&record.payload).unwrap())
            .collect()
    }

    fn unreadable(len: usize) -> ImageSource {
        ImageSource::new(ImageMediaType::Png, "A".repeat(len).into())
    }

    #[test]
    fn records_within_the_limit_are_untouched() {
        let original = records(&[message(&[image(&noise_image(BIG_SIDE, BIG_SIDE))])]);
        let mut fitted = original.clone();
        fit(&mut fitted, size(&original));
        assert_eq!(fitted, original);
    }

    /// Only what is too large gives way, wherever the record holds it.
    #[test]
    fn the_largest_images_shrink_and_the_rest_stays_as_it_was() {
        let (big, small) = (
            noise_image(BIG_SIDE, BIG_SIDE),
            noise_image(SMALL_SIDE, SMALL_SIDE),
        );
        let output =
            json!({ "t": "out", "id": "view", "d": { "Image": { "source": big, "text": TEXT } } });
        let group =
            json!({ "t": "group", "records": [message(&[image(&small), image(&big)]), output] });
        let mut fitted = records(&[group.clone(), message(&[image(&small)])]);
        let limit = size(&fitted) / 2;

        let values = fit(&mut fitted, limit);

        assert!(size(&fitted) <= limit);
        assert_eq!(fitted[0].kind, "group");
        assert_eq!(values[1], message(&[image(&small)]));
        let mut expected = group;
        for path in ["/records/0/d/content/1/source", "/records/1/d/Image/source"] {
            let source = ImageSource::deserialize(values[0].pointer(path).unwrap()).unwrap();
            assert!(
                compress_image(&source, limit).is_some(),
                "{path} must stay readable"
            );
            *expected.pointer_mut(path).unwrap() = json!(source);
        }
        assert_eq!(values[0], expected);
    }

    /// Nothing can show an image that cannot be read, and its bytes would hold
    /// up every later record.
    #[test]
    fn an_unreadable_image_over_the_limit_loses_its_data() {
        let small = noise_image(SMALL_SIDE, SMALL_SIDE);
        let broken = unreadable(small.data.len() * 4);
        let mut fitted = records(&[message(&[image(&small), image(&broken)])]);
        let limit = size(&fitted) / 2;
        let values = fit(&mut fitted, limit);
        assert_eq!(values, [message(&[image(&small), image(&unreadable(0))])]);
    }

    #[test_case(vec![] ; "without_images")]
    #[test_case(vec![image(&noise_image(SMALL_SIDE, SMALL_SIDE))] ; "with_an_image")]
    fn text_over_the_limit_is_left_to_the_store(mut content: Vec<Value>) {
        content.push(json!({ "type": "text", "text": TEXT.repeat(BIG_SIDE as usize) }));
        let original = records(&[message(&content)]);
        let mut fitted = original.clone();
        fit(&mut fitted, TEXT.len());
        assert_eq!(fitted, original);
    }

    #[test_case(&[10, 10], 20 => usize::MAX ; "all_fit")]
    #[test_case(&[30, 30, 30], 30 => 10 ; "equal_images_share_equally")]
    #[test_case(&[90, 10, 90], 110 => 50 ; "a_small_one_leaves_its_rest")]
    #[test_case(&[5], 0 => 0 ; "no_room")]
    fn share_of_each_image(sizes: &[usize], room: usize) -> usize {
        fair_share(sizes.to_vec(), room)
    }
}
