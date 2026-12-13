//! Clipboard access for explicit copy and paste actions.
use std::future::Future;
#[cfg(target_os = "linux")]
use std::io::IsTerminal;
#[cfg(unix)]
use std::io::{self, Write};
#[cfg(unix)]
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use base64::Engine;
use pi_rs::{Error, ImageContent, Result};
use pi_rs_workbench::image_profile::{self, ImageResizeProfile};

#[cfg(unix)]
const OSC52_LIMIT: usize = 100_000;
const BROWSER_COPY_TIMEOUT: Duration = Duration::from_secs(5);
const RADIUS_TERMINAL_COPY_TIMEOUT: Duration = Duration::from_millis(250);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BrowserUrlCopy {
    Copied,
    TerminalRequested,
    Failed,
}

pub(super) fn remote_terminal() -> bool {
    ["SSH_CONNECTION", "SSH_CLIENT", "MOSH_CONNECTION"]
        .into_iter()
        .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()))
        || std::env::var_os("PI_CLIPBOARD_OSC52").is_some_and(|value| value == "1")
}

#[derive(Clone, Default)]
pub(super) struct RadiusTerminalCopy {
    #[cfg(unix)]
    incomplete_osc: Arc<AtomicBool>,
}

impl RadiusTerminalCopy {
    pub(super) fn ready_for_frame(&self) -> bool {
        #[cfg(unix)]
        if self.incomplete_osc.load(Ordering::Relaxed) {
            // Abort the unfinished string before painting another frame.
            let abort = open_nonblocking_stdout_tty().and_then(|mut output| output.write(b"\x18"));
            if abort.is_err_and(|error| error.kind() == io::ErrorKind::WouldBlock) {
                return false;
            }
            self.incomplete_osc.store(false, Ordering::Relaxed);
        }
        true
    }

    async fn send(&self, url: &str) -> bool {
        #[cfg(unix)]
        {
            if self.incomplete_osc.load(Ordering::Relaxed) {
                return false;
            }
            let Some(sequence) = osc52_sequence(url) else {
                return false;
            };
            let Ok(output) = open_nonblocking_stdout_tty() else {
                return false;
            };
            write_radius_osc52(output, sequence.as_bytes(), &self.incomplete_osc).await
        }
        #[cfg(not(unix))]
        {
            let _ = url;
            // The console has no independently opened nonblocking writer.
            false
        }
    }
}

pub(super) fn start_radius_url_copy(
    url: String,
    terminal: RadiusTerminalCopy,
) -> tokio::sync::oneshot::Receiver<BrowserUrlCopy> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let native = async {
            #[cfg(target_os = "linux")]
            if crate::platform::is_wsl() {
                return super::clipboard_wsl::copy_radius_url_native(&url).await;
            }
            super::sessions::copy_text_native_async(&url).await.is_ok()
        };
        deliver_radius_url_copy(sender, native, remote_terminal(), terminal.send(&url)).await;
    });
    receiver
}

async fn deliver_radius_url_copy(
    mut sender: tokio::sync::oneshot::Sender<BrowserUrlCopy>,
    native: impl Future<Output = bool>,
    remote: bool,
    terminal: impl Future<Output = bool>,
) {
    let status = tokio::select! {
        biased;
        _ = sender.closed() => return,
        status = resolve_radius_url_copy(native, remote, terminal) => status,
    };
    let _ = sender.send(status);
}

async fn resolve_radius_url_copy(
    native: impl Future<Output = bool>,
    remote: bool,
    terminal: impl Future<Output = bool>,
) -> BrowserUrlCopy {
    let copied = tokio::time::timeout(BROWSER_COPY_TIMEOUT, native)
        .await
        .unwrap_or(false);
    // Try the native clipboard first, then also reach the client over SSH.
    // A successful terminal write cannot confirm the clipboard was updated.
    let terminal_requested = (remote || !copied)
        && tokio::select! {
            biased;
            _ = tokio::time::sleep(RADIUS_TERMINAL_COPY_TIMEOUT) => false,
            sent = terminal => sent,
        };
    if copied {
        BrowserUrlCopy::Copied
    } else if terminal_requested {
        BrowserUrlCopy::TerminalRequested
    } else {
        BrowserUrlCopy::Failed
    }
}

#[cfg(unix)]
fn open_nonblocking_stdout_tty() -> io::Result<std::fs::File> {
    use std::ffi::{CStr, OsStr};
    use std::os::{
        fd::AsRawFd,
        unix::{ffi::OsStrExt, fs::OpenOptionsExt},
    };

    let stdout = io::stdout();
    let mut path = [0; libc::PATH_MAX as usize];
    // ttyname_r returns the pathname for stdout's terminal, which need not
    // be the controlling tty. Reopening it gives us independent file flags.
    let err = unsafe { libc::ttyname_r(stdout.as_raw_fd(), path.as_mut_ptr(), path.len()) };
    if err != 0 {
        return Err(io::Error::from_raw_os_error(err));
    }
    let path = OsStr::from_bytes(unsafe { CStr::from_ptr(path.as_ptr()) }.to_bytes());
    std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY)
        .open(path)
}

#[cfg(unix)]
async fn write_radius_osc52(
    mut output: impl Write,
    sequence: &[u8],
    incomplete_osc: &AtomicBool,
) -> bool {
    loop {
        match output.write(sequence) {
            Ok(written) if written == sequence.len() => return true,
            Ok(written) => {
                // Do not interleave the remainder with regular TUI output.
                // The next frame will cancel the unfinished control string.
                if written > 0 {
                    incomplete_osc.store(true, Ordering::Relaxed);
                }
                return false;
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(_) => return false,
        }
    }
}

#[cfg(unix)]
pub(super) fn osc52_sequence(text: &str) -> Option<String> {
    if text.len() > OSC52_LIMIT / 4 * 3 {
        return None;
    }
    let encoded = base64::engine::general_purpose::STANDARD.encode(text);
    Some(format!("\x1b]52;c;{encoded}\x07"))
}

#[cfg(target_os = "linux")]
pub(super) fn emit_osc52(text: &str) -> bool {
    let stdout = std::io::stdout();
    if !stdout.is_terminal() {
        return false;
    }
    osc52_sequence(text).is_some_and(|sequence| {
        let mut stdout = stdout.lock();
        stdout.write_all(sequence.as_bytes()).is_ok() && stdout.flush().is_ok()
    })
}

#[derive(Debug)]
pub enum Content {
    Text(String),
    Files(Vec<std::path::PathBuf>),
    Image(ImageContent),
}
pub fn read(auto_resize: bool, profile: Option<ImageResizeProfile>) -> Result<Content> {
    let mut clipboard = arboard::Clipboard::new();
    if let Ok(clipboard) = &mut clipboard {
        if let Ok(paths) = clipboard.get().file_list()
            && !paths.is_empty()
        {
            file_text(&paths, false)?;
            return Ok(Content::Files(paths));
        }
        if let Ok(image) = clipboard.get_image() {
            return prepare(image, auto_resize, profile).map(Content::Image);
        }
    }

    #[cfg(target_os = "linux")]
    let wsl = crate::platform::is_wsl();
    #[cfg(target_os = "linux")]
    if wsl
        && let Some(image) = super::clipboard_wsl::read_image()
            .and_then(|bytes| prepare_wsl_png(&bytes, auto_resize, profile).ok())
    {
        return Ok(Content::Image(image));
    }

    let native_text = clipboard
        .map_err(|error| Error::Config(format!("clipboard unavailable: {error}")))
        .and_then(|mut clipboard| {
            clipboard.get_text().map_err(|error| {
                Error::Config(format!(
                    "clipboard contains no readable files, image or text: {error}"
                ))
            })
        });
    #[cfg(target_os = "linux")]
    if wsl
        && native_text.as_ref().map_or(true, String::is_empty)
        && let Some(text) = super::clipboard_wsl::read_text()
    {
        return Ok(Content::Text(text));
    }
    native_text.map(Content::Text)
}

#[cfg(any(target_os = "linux", all(unix, test)))]
pub(super) fn prepare_wsl_png(
    bytes: &[u8],
    auto_resize: bool,
    profile: Option<ImageResizeProfile>,
) -> Result<ImageContent> {
    use image::ImageDecoder;

    let mut reader =
        image::ImageReader::with_format(std::io::Cursor::new(bytes), image::ImageFormat::Png);
    let mut limits = image::Limits::default();
    limits.max_alloc = Some(IMAGE_PIXEL_LIMIT as u64);
    reader.limits(limits);
    let map_error = |error| Error::Config(format!("cannot decode clipboard PNG: {error}"));
    let decoder = reader.into_decoder().map_err(map_error)?;
    let (width, height) = decoder.dimensions();
    validate_pixel_size(width as usize, height as usize)?;
    if decoder.total_bytes() > IMAGE_PIXEL_LIMIT as u64 {
        return Err(Error::Config(
            "clipboard image dimensions exceed the image limit".into(),
        ));
    }
    let pixels = image::DynamicImage::from_decoder(decoder).map_err(map_error)?;
    prepare_pixels(pixels, auto_resize, profile)
}

pub fn file_text(paths: &[std::path::PathBuf], shell: bool) -> Result<String> {
    let mut formatted = Vec::with_capacity(paths.len());
    let mut bytes = 0usize;
    for path in paths {
        let path = path
            .to_str()
            .ok_or_else(|| Error::Config("clipboard path is not UTF-8".into()))?;
        if path.chars().any(char::is_control) {
            return Err(Error::Config(
                "clipboard path contains control characters".into(),
            ));
        }
        let path = if shell {
            if cfg!(windows) {
                format!("'{}'", path.replace('\'', "''"))
            } else {
                shell_words::quote(path).into_owned()
            }
        } else {
            path.to_owned()
        };
        bytes = bytes.saturating_add(path.len()).saturating_add(1);
        if bytes > 1024 * 1024 {
            return Err(Error::Config("clipboard file list exceeds 1 MiB".into()));
        }
        formatted.push(path);
    }
    Ok(formatted.join(if shell { " " } else { "\n" }))
}

fn prepare(
    image: arboard::ImageData<'_>,
    auto_resize: bool,
    profile: Option<ImageResizeProfile>,
) -> Result<ImageContent> {
    if validate_pixel_size(image.width, image.height)? != image.bytes.len() {
        return Err(Error::Config(
            "clipboard image dimensions exceed the image limit".into(),
        ));
    }
    let width = u32::try_from(image.width)
        .map_err(|_| Error::Config("clipboard image is too wide".into()))?;
    let height = u32::try_from(image.height)
        .map_err(|_| Error::Config("clipboard image is too tall".into()))?;
    let pixels = image::RgbaImage::from_raw(width, height, image.bytes.into_owned())
        .ok_or_else(|| Error::Config("invalid clipboard pixels".into()))?;
    prepare_pixels(
        image::DynamicImage::ImageRgba8(pixels),
        auto_resize,
        profile,
    )
}

const IMAGE_PIXEL_LIMIT: usize = 128 * 1024 * 1024;

fn validate_pixel_size(width: usize, height: usize) -> Result<usize> {
    width
        .checked_mul(height)
        .and_then(|size| size.checked_mul(4))
        .filter(|size| (1..=IMAGE_PIXEL_LIMIT).contains(size))
        .ok_or_else(|| Error::Config("clipboard image dimensions exceed the image limit".into()))
}

fn prepare_pixels(
    pixels: image::DynamicImage,
    auto_resize: bool,
    profile: Option<ImageResizeProfile>,
) -> Result<ImageContent> {
    if auto_resize && let Some(profile) = profile {
        let prepared = image_profile::prepare_pixels(pixels, profile)?;
        return Ok(ImageContent {
            data: base64::engine::general_purpose::STANDARD.encode(prepared.bytes),
            mime_type: prepared.mime_type.into(),
        });
    }
    let prepared = pi_rs_workbench::coding::prepare_image_with_resize(pixels, auto_resize)?;
    Ok(ImageContent {
        data: base64::engine::general_purpose::STANDARD.encode(prepared.png),
        mime_type: "image/png".into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::borrow::Cow;

    #[tokio::test(start_paused = true)]
    async fn radius_url_copy_times_out_and_marks_terminal_request_unverified() {
        let (native, cancelled) = tokio::sync::oneshot::channel::<()>();
        let unresponsive = async move {
            let _native = native;
            std::future::pending::<bool>().await
        };
        let status = tokio::time::timeout(
            BROWSER_COPY_TIMEOUT + Duration::from_secs(1),
            resolve_radius_url_copy(unresponsive, false, std::future::ready(true)),
        )
        .await
        .expect("the fallback must run before the outer deadline");
        assert!(cancelled.await.is_err());
        assert_eq!(status, BrowserUrlCopy::TerminalRequested);
    }

    #[tokio::test]
    async fn radius_url_copy_tries_native_before_requesting_remote_terminal_copy() {
        let native_tried = std::cell::Cell::new(false);
        let native = async {
            native_tried.set(true);
            true
        };
        let terminal_tried = std::cell::Cell::new(false);
        let status = resolve_radius_url_copy(native, true, async {
            assert!(native_tried.get());
            terminal_tried.set(true);
            false
        })
        .await;
        assert!(terminal_tried.get());
        assert_eq!(status, BrowserUrlCopy::Copied);
        assert_eq!(
            resolve_radius_url_copy(std::future::ready(false), true, std::future::ready(false))
                .await,
            BrowserUrlCopy::Failed
        );
    }

    #[cfg(unix)]
    struct DummyRadiusTerminal<'a> {
        blocked: &'a std::cell::Cell<bool>,
        output: &'a std::cell::RefCell<Vec<u8>>,
        first_attempt: Option<tokio::sync::oneshot::Sender<()>>,
    }

    #[cfg(unix)]
    impl Write for DummyRadiusTerminal<'_> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if let Some(sender) = self.first_attempt.take() {
                let _ = sender.send(());
            }
            if self.blocked.get() {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            self.output.borrow_mut().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn radius_remote_osc52_times_out_when_terminal_is_full() {
        let (first_attempt, started) = tokio::sync::oneshot::channel();
        let blocked = std::cell::Cell::new(true);
        let output = std::cell::RefCell::new(Vec::new());
        let terminal = DummyRadiusTerminal {
            blocked: &blocked,
            output: &output,
            first_attempt: Some(first_attempt),
        };
        let sequence = osc52_sequence("https://radius.example/authorize?state=fixture").unwrap();
        let incomplete_osc = AtomicBool::new(false);
        let (sender, mut receiver) = tokio::sync::oneshot::channel();
        let copy = deliver_radius_url_copy(
            sender,
            std::future::ready(false),
            true,
            write_radius_osc52(terminal, sequence.as_bytes(), &incomplete_osc),
        );
        tokio::time::timeout(
            RADIUS_TERMINAL_COPY_TIMEOUT + Duration::from_secs(1),
            async {
                tokio::join!(copy, async {
                    started.await.unwrap();
                    assert!(matches!(
                        receiver.try_recv(),
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                    ));
                    assert_eq!(receiver.await.unwrap(), BrowserUrlCopy::Failed);
                });
            },
        )
        .await
        .expect("terminal backpressure must not prevent the copy deadline");
        assert!(output.borrow().is_empty());
        assert!(!incomplete_osc.load(Ordering::Relaxed));
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn radius_remote_osc52_cancellation_drops_waiting_write() {
        let (first_attempt, started) = tokio::sync::oneshot::channel();
        let blocked = std::cell::Cell::new(true);
        let output = std::cell::RefCell::new(Vec::new());
        let terminal = DummyRadiusTerminal {
            blocked: &blocked,
            output: &output,
            first_attempt: Some(first_attempt),
        };
        let sequence = osc52_sequence("https://radius.example/authorize?state=fixture").unwrap();
        let incomplete_osc = AtomicBool::new(false);
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let copy = deliver_radius_url_copy(
            sender,
            std::future::ready(false),
            true,
            write_radius_osc52(terminal, sequence.as_bytes(), &incomplete_osc),
        );
        tokio::join!(copy, async {
            started.await.unwrap();
            drop(receiver);
            blocked.set(false);
        });
        assert!(output.borrow().is_empty(), "the URL must never be written");
        assert!(!incomplete_osc.load(Ordering::Relaxed));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn radius_remote_osc52_short_write_marks_sequence_for_abort() {
        let sequence = osc52_sequence("https://radius.example/authorize?state=fixture").unwrap();
        let mut terminal = [0; 8];
        let incomplete_osc = AtomicBool::new(false);
        assert!(!write_radius_osc52(&mut terminal[..], sequence.as_bytes(), &incomplete_osc).await);
        assert_eq!(&terminal[..], &sequence.as_bytes()[..8]);
        assert!(incomplete_osc.load(Ordering::Relaxed));
    }

    #[test]
    fn clipboard_file_paths_are_bounded_and_shell_quoted() {
        let paths = vec!["/tmp/one file".into(), "/tmp/two'file".into()];
        assert_eq!(
            file_text(&paths, false).unwrap(),
            "/tmp/one file\n/tmp/two'file"
        );
        let quoted = file_text(&paths, true).unwrap();
        if cfg!(windows) {
            assert_eq!(quoted, "'/tmp/one file' '/tmp/two''file'");
        } else {
            assert_eq!(
                shell_words::split(&quoted).unwrap(),
                vec!["/tmp/one file", "/tmp/two'file"]
            );
        }
        assert!(file_text(&["/tmp/line\ncommand".into()], false).is_err());
        assert!(file_text(&["x".repeat(1024 * 1024).into()], true).is_err());
    }

    #[test]
    fn clipboard_pixels_preserve_alpha_and_validate_dimensions() {
        let image = prepare(
            arboard::ImageData {
                width: 1,
                height: 1,
                bytes: Cow::Borrowed(&[255, 0, 0, 80]),
            },
            true,
            None,
        )
        .unwrap();
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(image.data)
            .unwrap();
        let decoded = image::load_from_memory(&bytes).unwrap().to_rgba8();
        assert_eq!(decoded.get_pixel(0, 0).0, [255, 0, 0, 80]);
        assert!(
            prepare(
                arboard::ImageData {
                    width: usize::MAX,
                    height: 2,
                    bytes: Cow::Borrowed(&[])
                },
                true,
                None,
            )
            .is_err()
        );
        assert!(
            prepare(
                arboard::ImageData {
                    width: 2,
                    height: 1,
                    bytes: Cow::Borrowed(&[0; 4])
                },
                true,
                None,
            )
            .is_err()
        );
    }
}
