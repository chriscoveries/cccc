use base64::Engine;
use std::io::{Cursor, Write};
use std::path::Path;

pub fn write_files(root: &Path) -> [(&'static str, Vec<u8>, &'static str); 3] {
    let png = base64::engine::general_purpose::STANDARD
        .decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/lWQAAAAASUVORK5CYII=")
        .expect("PNG");
    let pdf = b"%PDF-1.4\n1 0 obj << /Type /Catalog >> endobj\n%%EOF\n".to_vec();
    let mut archive = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for (name, content) in [
        (
            "[Content_Types].xml",
            r#"<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Override PartName="/ppt/presentation.xml" ContentType="application/vnd.openxmlformats-officedocument.presentationml.presentation.main+xml"/></Types>"#,
        ),
        ("ppt/presentation.xml", "<p:presentation/>"),
    ] {
        archive
            .start_file(name, zip::write::SimpleFileOptions::default())
            .expect("PPTX entry");
        archive.write_all(content.as_bytes()).expect("PPTX bytes");
    }
    let pptx = archive.finish().expect("PPTX").into_inner();
    let files = [
        ("fixture.png", png, "image/png"),
        ("fixture.pdf", pdf, "application/pdf"),
        (
            "fixture.pptx",
            pptx,
            "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        ),
    ];
    for (name, bytes, _) in &files {
        std::fs::write(root.join(name), bytes).expect("fixture file");
    }
    files
}
