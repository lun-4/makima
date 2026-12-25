//! Records over the limit of every store. A session keeps its images and texts
//! as they arrived, and one record over the limit would block every record
//! queued after it in a remote store, or could not be read back through one. So
//! the saved record gives way: its longest texts are cut and its images shrink.
//! The running session keeps the originals.

use std::cmp::Reverse;
use std::sync::Arc;

use makima_domain::id::MakimaId;
use makima_providers::{ImageSource, compress_image, json_len};
use makima_storage::StorageError;
use makima_storage::sessions::{SessionError, encode_records, journal_records};
use makima_storage::store::RecordIn;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::warn;

use crate::ToolOutput;

/// A shorter value can be an id or a path, which has to stay as it is, or
/// already a note.
const MIN_CUT_BYTES: usize = 4 << 10;
/// The most image data one call carries. A call to a storage server has to
/// arrive within its timeout of 30 seconds, or it is sent again forever, so
/// this is what a link of about 1 MiB/s can take. Images can shrink to fit it;
/// a text would be lost, so only the limit of a record holds it back.
const IMAGE_BYTES_PER_CALL: usize = 32 << 20;
/// Providers refuse these when they come back changed.
const SEALED_BLOCKS: [&str; 2] = ["thinking", "redacted_thinking"];
const SEALED_FIELD: &str = "thought_signature";

/// The bytes the JSON of `value` takes as the payload of a record in a message
/// to a storage server, which escapes it once more.
pub(crate) fn payload_len<T: Serialize>(value: &T) -> usize {
    serde_json::to_string(value).map_or(0, |payload| json_len(&payload))
}

/// Brings `records` down to `limit` bytes together, counted as
/// `MAX_RECORD_BYTES` is. Texts give way only when they are over the limit
/// without the images, the longest first, and leave a note with their size.
/// Whole tool outputs and inputs follow when that is not enough. Then the
/// largest images are compressed, until all fit in what is left and in
/// `IMAGE_BYTES_PER_CALL`. One that cannot be loses its data, and a request
/// carries a note in its place. Records that fit stay as they are.
pub(super) fn fit_records(
    session_id: MakimaId,
    records: &mut [RecordIn],
    limit: usize,
) -> Result<(), SessionError> {
    let total = json_len(&records);
    // Too small to hold too many images, like nearly every record, so it is
    // not worth a parse.
    if total <= limit.min(IMAGE_BYTES_PER_CALL) {
        return Ok(());
    }
    let mut values: Vec<Value> = records
        .iter()
        .map(|record| serde_json::from_str(&record.payload))
        .collect::<Result<_, _>>()
        .map_err(StorageError::from)?;
    let images: usize = values.iter_mut().map(image_bytes).sum();
    if total <= limit && images <= IMAGE_BYTES_PER_CALL {
        return Ok(());
    }
    let mut text = total - images;
    if text > limit {
        let room = limit - images.min(limit / 2);
        text -= cut_texts(&mut values, false, text - room);
    }
    if text > limit {
        text -= cut_texts(&mut values, true, text - limit);
    }
    let room = limit.saturating_sub(text).min(IMAGE_BYTES_PER_CALL);
    let compressed = compress_images(&mut values, room);
    warn!(%session_id, total, limit, cut = total - images - text, compressed, "saved less of a record than the session holds");
    let fitted = journal_records(&encode_records(&values)?)?;
    for (record, fitted) in records.iter_mut().zip(fitted) {
        *record = fitted;
    }
    Ok(())
}

/// A value that can give way to a smaller one.
struct Cut<'a> {
    place: &'a mut Value,
    with: Value,
    frees: usize,
}

impl<'a> Cut<'a> {
    fn new(place: &'a mut Value, with: Value) -> Self {
        let text = payload_len(place) - image_bytes(place);
        Self {
            frees: text.saturating_sub(payload_len(&with)),
            place,
            with,
        }
    }
}

fn note(bytes: usize) -> String {
    format!("[system: {bytes} bytes cut here, too large to save with the session]")
}

/// Offers `place`, which holds `bytes`, for what `with` makes of the note.
fn offer<'a>(
    cuts: &mut Vec<Cut<'a>>,
    place: &'a mut Value,
    bytes: usize,
    with: impl FnOnce(String) -> Value,
) {
    if bytes >= MIN_CUT_BYTES {
        cuts.push(Cut::new(place, with(note(bytes))));
    }
}

fn plain(text: String) -> Value {
    json!(ToolOutput::Plain(text.into()))
}

/// Cuts the largest texts until `excess` bytes are gone, and returns how many
/// are. `whole` gives up tool outputs and inputs that hold many small ones.
fn cut_texts(records: &mut [Value], whole: bool, excess: usize) -> usize {
    let mut cuts = Vec::new();
    for record in records {
        collect_cuts(record, whole, &mut cuts);
    }
    cuts.sort_unstable_by_key(|cut| Reverse(cut.frees));
    let mut freed = 0;
    for cut in cuts {
        if freed >= excess || cut.frees == 0 {
            break;
        }
        freed += cut.frees;
        *cut.place = cut.with;
    }
    freed
}

/// No record is ever dropped, as a later one can name the ids in it.
fn collect_cuts<'a>(record: &'a mut Value, whole: bool, cuts: &mut Vec<Cut<'a>>) {
    if record["t"] == "group" {
        for record in record["records"].as_array_mut().into_iter().flatten() {
            collect_cuts(record, whole, cuts);
        }
    } else if let Some(path) = output_path(record) {
        if let Some(output) = record.pointer_mut(path) {
            collect_output(output, whole, cuts);
        }
    } else if whole {
        collect_inputs(record, cuts);
    } else {
        collect_texts(record, cuts);
    }
}

/// Where `record` holds the output of a tool, if it does. Older versions saved
/// one by itself, without its call.
fn output_path(record: &Value) -> Option<&'static str> {
    match record["t"].as_str()? {
        "out" => Some("/d"),
        "call" if record["d"]["output"].is_object() => Some("/d/output"),
        _ => None,
    }
}

/// Both files of a diff go together, as one against a note would show a change
/// nobody made.
fn collect_output<'a>(output: &'a mut Value, whole: bool, cuts: &mut Vec<Cut<'a>>) {
    if whole {
        let bytes = output.to_string().len();
        offer(cuts, output, bytes, plain);
    } else if output["Diff"].is_object() {
        let text = |field: &str| output["Diff"][field].as_str().unwrap_or_default();
        let files = text("before").len() + text("after").len();
        let summary = text("summary").to_owned();
        offer(cuts, output, files, |note| {
            plain(format!("{summary}\n{note}"))
        });
    } else {
        collect_texts(output, cuts);
    }
}

/// The history holds the input of a call the model made, and the record of the
/// call that of one which another call made.
fn collect_inputs<'a>(value: &'a mut Value, cuts: &mut Vec<Cut<'a>>) {
    let is_call = value["type"] == "tool_use" || value["op"] == "opened";
    if is_call && value["input"].is_object() {
        let input = &mut value["input"];
        let bytes = input.to_string().len();
        offer(cuts, input, bytes, |note| json!({ "cut": note }));
        return;
    }
    match value {
        Value::Array(items) => items.iter_mut().for_each(|item| collect_inputs(item, cuts)),
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|field| collect_inputs(field, cuts)),
        _ => {}
    }
}

fn collect_texts<'a>(value: &'a mut Value, cuts: &mut Vec<Cut<'a>>) {
    if let Some(bytes) = value.as_str().map(str::len) {
        offer(cuts, value, bytes, Value::from);
        return;
    }
    let kind = value["type"].as_str();
    if kind.is_some_and(|kind| SEALED_BLOCKS.contains(&kind)) || as_image(value).is_some() {
        return;
    }
    match value {
        Value::Array(items) => items.iter_mut().for_each(|item| collect_texts(item, cuts)),
        Value::Object(fields) => fields
            .iter_mut()
            .filter(|(name, _)| *name != SEALED_FIELD)
            .for_each(|(_, field)| collect_texts(field, cuts)),
        _ => {}
    }
}

/// Compresses the largest images until all have `room`, and returns how many.
fn compress_images(records: &mut [Value], room: usize) -> usize {
    let mut images = Vec::new();
    for record in records {
        collect_images(record, &mut images);
    }
    let sizes = images.iter().map(|(_, source)| source.data.len()).collect();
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
    compressed
}

fn image_bytes(value: &mut Value) -> usize {
    let mut images = Vec::new();
    collect_images(value, &mut images);
    images.iter().map(|(_, source)| source.data.len()).sum()
}

fn as_image(value: &Value) -> Option<ImageSource> {
    value
        .is_object()
        .then(|| ImageSource::deserialize(value).ok())
        .flatten()
}

fn collect_images<'a>(value: &'a mut Value, images: &mut Vec<(&'a mut Value, ImageSource)>) {
    if let Some(source) = as_image(value) {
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
    use std::iter;

    use makima_providers::ImageMediaType;
    use makima_providers::test_util::noise_image;
    use makima_storage::store::MAX_RECORD_BYTES;
    use test_case::test_case;

    use super::*;
    use crate::session::writer::Record;

    const BIG_SIDE: u32 = 128;
    const SMALL_SIDE: u32 = 16;
    const TEXT: &str = "a \"quoted\" caption";
    const CALL: &str = "call-1";
    const SEQ: u64 = 7;
    const SMALL_LIMIT: usize = 2 * MIN_CUT_BYTES;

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
        json_len(&records)
    }

    fn fit(records: &mut [RecordIn], limit: usize) -> Vec<Value> {
        fit_records(MakimaId::generate(), records, limit).unwrap();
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

    /// Images take the time of a call, so they shrink before a record is over its
    /// limit. A text of the same size cannot shrink, only get lost.
    #[test]
    fn images_shrink_to_what_one_call_carries_and_text_does_not() {
        const EACH: usize = 12 << 20;
        /// Zero bytes in base64. A decoder ignores what follows the end of a PNG.
        const TRAILING: char = 'A';
        let small = noise_image(SMALL_SIDE, SMALL_SIDE);
        let mut data = small.data.trim_end_matches('=').to_owned();
        data.extend(iter::repeat_n(TRAILING, EACH - data.len()));
        let large = image(&ImageSource::new(small.media_type, data.into()));
        let text = |bytes: usize| json!({ "type": "text", "text": "x".repeat(bytes) });

        let mut with_images = records(&[message(&[large.clone(), large.clone(), large, text(1)])]);
        assert!(size(&with_images) < MAX_RECORD_BYTES);
        let values = fit(&mut with_images, MAX_RECORD_BYTES);
        let content = values[0]["d"]["content"].as_array().unwrap();
        let images: Vec<_> = content
            .iter()
            .filter_map(|block| as_image(&block["source"]))
            .collect();
        assert_eq!((images.len(), &content[3]), (3, &text(1)));
        assert!(images.iter().map(|image| image.data.len()).sum::<usize>() <= IMAGE_BYTES_PER_CALL);
        for image in &images {
            assert!(compress_image(image, EACH).is_some(), "unreadable image");
        }

        let original = records(&[message(&[text(3 * EACH)])]);
        let mut with_text = original.clone();
        fit(&mut with_text, MAX_RECORD_BYTES);
        assert!(with_text == original, "a text within the limit was changed");
    }

    /// Texts over the limit leave room for the images beside them, but at most
    /// half of it. An image larger than any text is never taken for one.
    #[test_case(1, 2 ; "an_image_that_fits_beside_them_is_kept")]
    #[test_case(2, 1 ; "images_do_not_take_all_the_room")]
    fn texts_and_images_share_the_limit(images: usize, kept: usize) {
        const TEXTS: usize = 5;
        let source = noise_image(BIG_SIDE, BIG_SIDE);
        let unit = source.data.len() / 10;
        let long = "x".repeat(6 * unit);
        let mut content = vec![image(&source); images];
        content.extend(vec![json!({ "type": "text", "text": long }); TEXTS]);
        let mut fitted = records(&[message(&content)]);
        let limit = 23 * unit;

        let values = fit(&mut fitted, limit);

        assert!(size(&fitted) <= limit);
        let (saved, texts) = values[0]["d"]["content"]
            .as_array()
            .unwrap()
            .split_at(images);
        assert_eq!(
            texts.iter().filter(|block| block["text"] == long).count(),
            kept
        );
        for block in saved {
            let saved = as_image(&block["source"]).unwrap();
            assert!(compress_image(&saved, limit).is_some(), "unreadable image");
            assert_eq!(saved == source, images == 1);
        }
    }

    /// A record can be cut more than once: here when its small texts alone are
    /// over the limit, and by a store that refuses it.
    #[test]
    fn a_note_is_not_cut_again() {
        let lines = |line: &str| vec![json!({ "type": "text", "text": line }); SMALL_LIMIT];
        let group = |output: ToolOutput, input: Value| {
            let call = json!({ "type": "tool_use", "id": CALL, "name": CALL, "input": input });
            let mut content = lines(TEXT);
            content.push(call);
            let out = json!({ "t": "out", "id": CALL, "d": output });
            json!({ "t": "group", "records": [out, message(&content)] })
        };
        let long = "x".repeat(4 * SMALL_LIMIT);
        let diff = ToolOutput::Diff {
            path: CALL.into(),
            before: long.clone(),
            after: long.clone(),
            summary: TEXT.into(),
        };
        let mut fitted = records(&[group(diff, json!({ "path": TEXT, "content": long }))]);

        let values = fit(&mut fitted, SMALL_LIMIT);

        let left = format!("{TEXT}\n{}", note(2 * long.len()));
        let input = json!({ "path": TEXT, "content": note(long.len()) });
        assert!(
            values == [group(ToolOutput::Plain(left.into()), input)],
            "a note was cut"
        );
    }

    /// The limit counts what a server gets: a quote is one byte of text, two in
    /// the payload and four in the message.
    #[test_case("x", 1 ; "plain_text")]
    #[test_case("\"", 4 ; "quotes")]
    #[test_case("\n", 3 ; "line_breaks")]
    #[test_case("\u{1b}", 7 ; "control_characters")]
    fn a_text_is_cut_once_the_message_is_over_the_limit(unit: &str, grows: usize) {
        let text = unit.repeat(SMALL_LIMIT);
        let original = records(&[message(&[json!({ "type": "text", "text": text })])]);
        assert!(
            (SMALL_LIMIT * grows..SMALL_LIMIT * grows + MIN_CUT_BYTES).contains(&size(&original))
        );

        let mut fitted = original.clone();
        fit(&mut fitted, size(&original));
        assert_eq!(fitted, original);
        let values = fit(&mut fitted, size(&original) - 1);

        let cut = json!({ "type": "text", "text": note(text.len()) });
        assert_eq!(values, [message(&[cut])]);
    }

    /// The longest text goes first, and the rest stays when that is enough: a
    /// message keeps its shape, its ids and what a provider signed.
    #[test]
    fn a_cut_message_is_still_valid() {
        let long = "x".repeat(4 * SMALL_LIMIT);
        let kept = "y".repeat(MIN_CUT_BYTES);
        let signed = "z".repeat(8 * SMALL_LIMIT);
        let id = MakimaId::generate();
        let call = |content: &str| {
            json!({ "t": "msg", "id": id, "agent": id, "seq": SEQ, "d": {
                "role": "assistant",
                "content": [
                    { "type": "thinking", "thinking": signed, "signature": signed },
                    { "type": "redacted_thinking", "data": signed },
                    { "type": "text", "text": kept },
                    { "type": "tool_use", "id": CALL, "name": "write", "thought_signature": signed,
                      "input": { "path": TEXT, "content": content } },
                ],
            }})
        };
        let mut fitted = records(&[call(&long)]);
        let limit = size(&fitted) - long.len() / 2;

        let values = fit(&mut fitted, limit);

        assert_eq!(values, [call(&note(long.len()))]);
        assert!(serde_json::from_value::<Record>(values[0].clone()).is_ok());
    }

    /// A text over the limit is no reason to take the images beside it.
    #[test]
    fn a_cut_text_leaves_the_images_alone() {
        let small = image(&noise_image(SMALL_SIDE, SMALL_SIDE));
        let text = |text: String| json!({ "type": "text", "text": text });
        let long = "x".repeat(4 * SMALL_LIMIT);
        let mut fitted = records(&[message(&[small.clone(), text(long.clone())])]);
        let values = fit(&mut fitted, 2 * SMALL_LIMIT);
        assert_eq!(values, [message(&[small, text(note(long.len()))])]);
    }

    /// Older versions saved the output of a call by itself.
    #[test_case(|output| json!({ "t": "call", "id": CALL, "d": { "op": "ended", "output": output, "written_path": CALL } }) ; "in_a_call")]
    #[test_case(|output| json!({ "t": "out", "id": CALL, "d": output }) ; "by_itself")]
    fn a_diff_loses_both_files_and_keeps_its_summary(record: fn(ToolOutput) -> Value) {
        let (before, after) = ("x".repeat(SMALL_LIMIT), "y".repeat(SMALL_LIMIT));
        let out = |output: ToolOutput| json!({ "t": "group", "records": [record(output)] });
        let left = format!("{TEXT}\n{}", note(before.len() + after.len()));
        let diff = ToolOutput::Diff {
            path: CALL.into(),
            before,
            after,
            summary: TEXT.into(),
        };
        let values = fit(&mut records(&[out(diff)]), SMALL_LIMIT * 3 / 2);
        assert_eq!(values, [out(ToolOutput::Plain(left.into()))]);
    }

    /// No single text is worth a cut here, so the whole output or input goes.
    #[test_case(json!({ "t": "out", "id": CALL, "d": { "ReadCode": {
        "path": TEXT, "start_line": 1, "lines": vec![TEXT; SMALL_LIMIT], "total_lines": 1,
    } } }), "/d", "/Plain/text" ; "tool_output")]
    #[test_case(json!({ "t": "call", "id": CALL, "d": { "op": "ended", "output": { "ReadCode": {
        "path": TEXT, "start_line": 1, "lines": vec![TEXT; SMALL_LIMIT], "total_lines": 1,
    } } } }), "/d/output", "/Plain/text" ; "output_of_a_call")]
    #[test_case(json!({ "t": "call", "id": CALL, "d": { "op": "opened", "tool": CALL,
        "input": { "items": vec![TEXT; SMALL_LIMIT] },
    } }), "/d/input", "/cut" ; "input_of_a_nested_call")]
    #[test_case(json!({ "t": "msg", "d": { "role": "assistant", "content": [
        { "type": "text", "text": TEXT },
        { "type": "tool_use", "id": CALL, "name": CALL, "input": { "items": vec![TEXT; SMALL_LIMIT] } },
    ] } }), "/d/content/1/input", "/cut" ; "tool_input")]
    fn many_small_texts_give_way_together(record: Value, cut_at: &str, note_at: &str) {
        let mut fitted = records(&[record.clone(), message(&[])]);

        let values = fit(&mut fitted, SMALL_LIMIT);

        assert!(size(&fitted) <= SMALL_LIMIT);
        let cut = values[0].pointer(cut_at).unwrap();
        let bytes = record.pointer(cut_at).unwrap().to_string().len();
        assert_eq!(cut.pointer(note_at), Some(&json!(note(bytes))));
        let mut expected = record;
        *expected.pointer_mut(cut_at).unwrap() = cut.clone();
        assert_eq!(values, [expected, message(&[])]);
        assert!(serde_json::from_value::<Record>(values[0].clone()).is_ok());
    }

    #[test_case(&[10, 10], 20 => usize::MAX ; "all_fit")]
    #[test_case(&[30, 30, 30], 30 => 10 ; "equal_images_share_equally")]
    #[test_case(&[90, 10, 90], 110 => 50 ; "a_small_one_leaves_its_rest")]
    #[test_case(&[5], 0 => 0 ; "no_room")]
    fn share_of_each_image(sizes: &[usize], room: usize) -> usize {
        fair_share(sizes.to_vec(), room)
    }
}
