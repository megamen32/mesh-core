//! Bounded prepared-WAV request adapter for the local GigaAM task.
use std::collections::BTreeMap;
pub const MAX_AUDIO: usize = 1024 * 1024;
pub const MAX_FORM: usize = MAX_AUDIO + 32 * 1024;
#[derive(Debug, PartialEq)]
pub enum Invalid { Bad, Unsupported, TooLarge }
fn locate(data: &[u8], needle: &[u8]) -> Option<usize> {
    data.windows(needle.len()).position(|part| part == needle)
}
pub fn parse(content_type: &str, data: &[u8]) -> Result<Vec<u8>, Invalid> {
    if data.len() > MAX_FORM { return Err(Invalid::TooLarge); }
    let mut parameters = content_type.split(';').map(str::trim);
    if parameters.next() != Some("multipart/form-data") { return Err(Invalid::Bad); }
    let boundary = parameters.next().and_then(|p| p.strip_prefix("boundary=")).ok_or(Invalid::Bad)?;
    let boundary = boundary.strip_prefix('"').and_then(|s|s.strip_suffix('"')).unwrap_or(boundary);
    if parameters.next().is_some() || boundary.is_empty() || boundary.len()>70 ||
        !boundary.bytes().all(|b|b.is_ascii_alphanumeric() || b"'()+_,-./:=?".contains(&b)) { return Err(Invalid::Bad); }
    let marker = format!("--{boundary}");
    let next = format!("\r\n{marker}");
    let mut rest = data.strip_prefix(marker.as_bytes()).ok_or(Invalid::Bad)?;
    let mut fields = BTreeMap::new();
    loop {
        if rest == b"--\r\n" || rest == b"--" { break; }
        rest = rest.strip_prefix(b"\r\n").ok_or(Invalid::Bad)?;
        let end = locate(rest, b"\r\n\r\n").filter(|n|*n<=8192).ok_or(Invalid::Bad)?;
        let headers = std::str::from_utf8(&rest[..end]).map_err(|_|Invalid::Bad)?;
        let mut disposition = None;
        let mut mime = None;
        for line in headers.split("\r\n") {
            let (name,value)=line.split_once(':').ok_or(Invalid::Bad)?;
            match name.to_ascii_lowercase().as_str() {
                "content-disposition" if disposition.is_none() => disposition=Some(value.trim()),
                "content-type" if mime.is_none() => mime=Some(value.trim()),
                _ => return Err(Invalid::Bad),
            }
        }
        let mut params=disposition.ok_or(Invalid::Bad)?.split(';').map(str::trim);
        if params.next()!=Some("form-data") {return Err(Invalid::Bad);}
        let mut name=None;
        let mut filename=false;
        for p in params {
            if let Some(v)=p.strip_prefix("name=\"").and_then(|v|v.strip_suffix('"')) {
                if name.replace(v).is_some() {return Err(Invalid::Bad);}
            } else if p.starts_with("filename=\"") && p.ends_with('"') && !filename {filename=true;}
            else {return Err(Invalid::Bad);}
        }
        let name=name.ok_or(Invalid::Bad)?;
        if !matches!(name,"file"|"model"|"stream"|"response_format") {return Err(Invalid::Unsupported);}
        if (name=="file")!=filename {return Err(Invalid::Bad);}
        if name=="file" && mime.is_some_and(|v| !matches!(v,"audio/wav"|"audio/x-wav"|"application/octet-stream")) {return Err(Invalid::Unsupported);}
        let payload=&rest[end+4..];
        let size=locate(payload,next.as_bytes()).ok_or(Invalid::Bad)?;
        if name=="file" && size>MAX_AUDIO {return Err(Invalid::TooLarge);}
        if name!="file" && size>256 {return Err(Invalid::Bad);}
        if fields.insert(name,&payload[..size]).is_some() {return Err(Invalid::Bad);}
        rest=&payload[size+next.len()..];
    }
    if fields.get("model").copied()!=Some(b"gigaam-v3".as_slice()) ||
        fields.get("stream").is_some_and(|v|*v!=b"false") ||
        fields.get("response_format").is_some_and(|v|*v!=b"json") {return Err(Invalid::Unsupported);}
    let audio=fields.get("file").ok_or(Invalid::Bad)?;
    if audio.len()<44 || !audio.starts_with(b"RIFF") || &audio[8..12]!=b"WAVE" {return Err(Invalid::Bad);}
    Ok(serde_json::to_vec(&serde_json::json!({"model":"gigaam-v3","audio_base64":data_encoding::BASE64.encode(audio)})).map_err(|_|Invalid::Bad)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    const CT: &str = "multipart/form-data; boundary=x";
    fn form(fields: &[(&str, &[u8])]) -> Vec<u8> {
        let mut body=Vec::new();
        for (name,data) in fields {
            body.extend(format!("--x\r\nContent-Disposition: form-data; name=\"{name}\"{}\r\n\r\n", if *name=="file" {"; filename=\"chunk.wav\""} else {""}).bytes());
            body.extend_from_slice(data); body.extend(b"\r\n");
        }
        body.extend(b"--x--\r\n");body
    }
    #[test]
    fn rejects_duplicate_fields_non_wav_and_excessive_audio() {
        let wav=b"RIFF\x24\0\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0\x80>\0\0\0}\0\0\x02\0\x10\0data\0\0\0\0";
        let fields=[("model", b"gigaam-v3".as_slice()),("file",wav.as_slice())];
        assert!(parse(CT,&form(&fields)).is_ok());
        assert_eq!(parse(CT,&form(&[fields[0],fields[0],fields[1]])),Err(Invalid::Bad));
        assert_eq!(parse(CT,&form(&[fields[0],("file",b"not wav")])),Err(Invalid::Bad));
        assert_eq!(parse(CT,&form(&[fields[0],("file",&vec![0;MAX_AUDIO+1])])),Err(Invalid::TooLarge));
        assert_eq!(parse("multipart/form-data; boundary=x; boundary=y",&form(&fields)),Err(Invalid::Bad));
        assert_eq!(parse(CT,&form(&[fields[0],fields[1],("stream",b"true")])),Err(Invalid::Unsupported));
    }
}
