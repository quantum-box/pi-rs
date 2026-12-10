use pi_rs::{Error, Result, UiRequest};
use tokio::sync::{
    oneshot::{self, error::TryRecvError},
    watch,
};

use super::{Item, LocalEditor, Picker, Selection, View};
use crate::{
    Cli,
    operation_models::{LlamaRouter, LlamaRouterAction, LlamaRouterCatalog, llama_hub},
};

const SEARCHING: &str = "Searching Hugging Face…";
const SEARCH_RESULTS: &str = "Hugging Face GGUF repositories";

#[derive(Default)]
pub(super) struct Manager {
    router: Option<LlamaRouter>,
    pending: Option<Pending>,
    confirmation: Option<(String, Picker)>,
    search: Option<Search>,
}

struct Pending {
    title: String,
    changing: bool,
    receiver: oneshot::Receiver<Result<(LlamaRouter, LlamaRouterCatalog)>>,
    download: Option<Download>,
}

struct Download {
    id: String,
    stop: Option<oneshot::Sender<()>>,
    progress: watch::Receiver<String>,
}

struct Search {
    parent: Picker,
    receiver: Option<oneshot::Receiver<Result<Vec<String>>>>,
}

enum Request {
    Catalog(Option<(LlamaRouterAction, String)>),
    Download(String),
}

impl Manager {
    pub(super) fn open(&mut self, args: &Cli, picker: &mut Option<Picker>) {
        self.router = None;
        self.start(args, picker, None);
    }

    pub(super) fn confirm(
        &mut self,
        picker: &mut Option<Picker>,
        catalog: Picker,
        action: LlamaRouterAction,
        id: String,
    ) {
        let title = format!("{} model? · {id}", action.verb());
        let approve = match action {
            LlamaRouterAction::Load => "Load selected model · router limits may evict other models",
            LlamaRouterAction::Unload => "Unload selected model",
        };
        self.confirmation(
            picker,
            catalog,
            title,
            "Cancel",
            approve,
            Selection::ConfirmLlamaChange { action, id },
        );
    }

    fn confirmation(
        &mut self,
        picker: &mut Option<Picker>,
        parent: Picker,
        title: String,
        decline: &str,
        approve: &str,
        selection: Selection,
    ) {
        *picker = Some(Picker::new(
            &title,
            vec![
                Item {
                    label: decline.into(),
                    selection: Selection::CancelLlamaChange,
                },
                Item {
                    label: approve.into(),
                    selection,
                },
            ],
        ));
        self.confirmation = Some((title, parent));
    }

    pub(super) fn back(&mut self, picker: &mut Option<Picker>) {
        *picker = self.confirmation.take().map(|(_, parent)| parent);
    }

    pub(super) fn submit_input(
        &mut self,
        args: &Cli,
        picker: &mut Option<Picker>,
        input: &str,
        search: bool,
    ) -> Result<()> {
        if search {
            let query = input.trim().to_owned();
            if query.is_empty() || query.len() > 256 {
                return Err(Error::Config(
                    "Enter a search term of up to 256 bytes".into(),
                ));
            }
            if let Some(parent) = picker.take() {
                let args = args.clone();
                self.search = Some(Search {
                    parent,
                    receiver: Some(background(
                        async move { llama_hub::search(&args, &query).await },
                    )),
                });
                *picker = Some(Picker::new(SEARCHING, Vec::new()));
            }
        } else {
            let id = llama_hub::target(input)?;
            if let Some(parent) = picker.take() {
                self.confirmation(
                    picker,
                    parent,
                    format!("Download GGUF? · {id}"),
                    "Cancel",
                    "Start download on the router",
                    Selection::ConfirmLlamaDownload(id),
                );
            }
        }
        Ok(())
    }

    pub(super) fn start(
        &mut self,
        args: &Cli,
        picker: &mut Option<Picker>,
        change: Option<(LlamaRouterAction, String)>,
    ) {
        self.request(args, picker, Request::Catalog(change));
    }

    pub(super) fn download(&mut self, args: &Cli, picker: &mut Option<Picker>, id: String) {
        self.request(args, picker, Request::Download(id));
    }

    fn request(&mut self, args: &Cli, picker: &mut Option<Picker>, request: Request) {
        self.confirmation = None;
        self.search = None;
        let changing = !matches!(request, Request::Catalog(None));
        let title = match &request {
            Request::Catalog(Some((LlamaRouterAction::Load, id))) => format!("Loading {id}…"),
            Request::Catalog(Some((LlamaRouterAction::Unload, id))) => format!("Unloading {id}…"),
            Request::Catalog(None) => "Reading llama.cpp router catalog…".into(),
            Request::Download(id) => format!("Downloading {id}…"),
        };
        let (download, control) = if let Request::Download(id) = &request {
            let (stop, stopped) = oneshot::channel();
            let (progress, updates) = watch::channel("Starting download…".into());
            let download = Download {
                id: id.clone(),
                stop: Some(stop),
                progress: updates,
            };
            *picker = Some(download_picker(&title, &download));
            (Some(download), Some((stopped, progress)))
        } else {
            let mut pending_picker = Picker::new(&title, Vec::new());
            if changing {
                pending_picker.show_feedback(Ok(
                    "Closing this view stops waiting. The router can finish an accepted request."
                        .into(),
                ));
            }
            *picker = Some(pending_picker);
            (None, None)
        };

        let args = args.clone();
        let router = self.router.clone();
        let receiver = background(async move {
            let router = match router {
                Some(router) => router,
                None => LlamaRouter::configured(&args)?,
            };
            let catalog = match request {
                Request::Catalog(change) => {
                    let change = change.as_ref().map(|(action, id)| (*action, id.as_str()));
                    router.catalog(&args, change).await?
                }
                Request::Download(id) => {
                    let (stopped, progress) = control.expect("download controls");
                    router.download(&args, &id, stopped, &progress).await?
                }
            };
            Ok((router, catalog))
        });
        self.pending = Some(Pending {
            title,
            changing,
            receiver,
            download,
        });
    }

    pub(super) fn confirm_stop(&mut self, picker: &mut Option<Picker>, parent: Picker) {
        let Some(download) = self
            .pending
            .as_ref()
            .and_then(|pending| pending.download.as_ref())
        else {
            return;
        };
        if download.stop.is_none() {
            *picker = Some(parent);
            return;
        }
        self.confirmation(
            picker,
            parent,
            format!("Stop download? · {}", download.id),
            "Continue download",
            "Stop selected download",
            Selection::ConfirmLlamaStopDownload,
        );
    }

    pub(super) fn stop_download(&mut self, picker: &mut Option<Picker>) {
        self.confirmation = None;
        if let Some(pending) = &mut self.pending
            && let Some(download) = &mut pending.download
            && let Some(stop) = download.stop.take()
        {
            let _ = stop.send(());
            *picker = Some(download_picker(&pending.title, download));
        }
    }

    fn poll_search(&mut self, picker: &mut Option<Picker>) -> bool {
        let Some(search) = &mut self.search else {
            return false;
        };
        let Some(receiver) = &mut search.receiver else {
            return false;
        };
        if picker
            .as_ref()
            .is_none_or(|picker| picker.title != SEARCHING)
        {
            self.search = None;
            return false;
        }
        let result = match receiver.try_recv() {
            Ok(result) => result,
            Err(TryRecvError::Empty) => return false,
            Err(TryRecvError::Closed) => Err(Error::Model("Hugging Face search stopped".into())),
        };
        search.receiver = None;
        match result {
            Ok(ids) if !ids.is_empty() => {
                let items = ids
                    .into_iter()
                    .map(|id| Item {
                        label: id.clone(),
                        selection: Selection::LlamaSearchResult(id),
                    })
                    .collect();
                *picker = Some(Picker::new(SEARCH_RESULTS, items));
            }
            result => {
                let mut parent = self.search.take().expect("search state").parent;
                parent.show_feedback(match result {
                    Ok(_) => Ok("No public GGUF repositories found".into()),
                    Err(error) => Err(error.to_string()),
                });
                *picker = Some(parent);
            }
        }
        true
    }

    pub(super) fn poll(&mut self, picker: &mut Option<Picker>) -> bool {
        if self.poll_search(picker) {
            return true;
        }
        if let Some((title, _)) = &self.confirmation
            && picker.as_ref().is_none_or(|picker| picker.title != *title)
        {
            self.confirmation = None;
        }
        let Some(pending) = &mut self.pending else {
            return false;
        };
        let confirming_stop = self
            .confirmation
            .as_ref()
            .is_some_and(|(_, parent)| parent.title == pending.title);
        if !confirming_stop
            && picker
                .as_ref()
                .is_none_or(|picker| picker.title != pending.title)
        {
            self.pending = None;
            return false;
        }
        let result = match pending.receiver.try_recv() {
            Ok(result) => result,
            Err(TryRecvError::Empty) => {
                if !confirming_stop
                    && let Some(download) = &mut pending.download
                    && download.stop.is_some()
                    && download.progress.has_changed().unwrap_or(false)
                    && let Some(picker) = picker
                {
                    picker.show_feedback(Ok(download.progress.borrow_and_update().clone()));
                    return true;
                }
                return false;
            }
            Err(TryRecvError::Closed) => {
                Err(Error::Model("llama.cpp router request stopped".into()))
            }
        };
        self.pending = None;
        self.confirmation = None;
        let (mut items, feedback, refresh) = match result {
            Ok((router, catalog)) => {
                self.router = Some(router);
                let feedback = catalog
                    .feedback
                    .map(|result| result.map_err(|error| error.to_string()))
                    .or_else(|| {
                        catalog
                            .rows
                            .is_empty()
                            .then(|| Ok("No models reported by the router".into()))
                    });
                let items = catalog
                    .rows
                    .into_iter()
                    .map(|row| {
                        let description = match row.source {
                            Some(source) => format!("{} · {source}", row.status),
                            None => row.status,
                        };
                        Item {
                            label: row.id.clone(),
                            selection: Selection::LlamaStatus {
                                id: row.id,
                                description,
                                action: row.action,
                            },
                        }
                    })
                    .collect::<Vec<_>>();
                (items, feedback, "Refresh status")
            }
            Err(error) => (Vec::new(), Some(Err(error.to_string())), "Retry"),
        };
        items.push(Item {
            label: refresh.into(),
            selection: Selection::RefreshLlamaStatus,
        });
        if self.router.is_some() {
            items.extend([
                Item {
                    label: "Download GGUF by repository".into(),
                    selection: Selection::LlamaDownloadInput,
                },
                Item {
                    label: "Search Hugging Face".into(),
                    selection: Selection::LlamaSearch,
                },
            ]);
        }
        let mut catalog = Picker::new("llama.cpp router status", items);
        if let Some(feedback) = feedback {
            catalog.show_feedback(feedback);
        }
        *picker = Some(catalog);
        true
    }
}

fn background<T: Send + 'static>(
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> oneshot::Receiver<Result<T>> {
    let (mut sender, receiver) = oneshot::channel();
    std::thread::spawn(move || {
        let runtime = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(error) => {
                let _ = sender.send(Err(error.into()));
                return;
            }
        };
        runtime.block_on(async {
            tokio::select! {
                biased;
                () = sender.closed() => {}
                result = work => { let _ = sender.send(result); }
            }
        });
    });
    receiver
}

fn download_picker(title: &str, download: &Download) -> Picker {
    let items = download.stop.is_some().then(|| Item {
        label: "Stop download…".into(),
        selection: Selection::LlamaStopDownload,
    });
    let mut picker = Picker::new(title, items.into_iter().collect());
    let status = if download.stop.is_some() {
        download.progress.borrow().clone()
    } else {
        "Stopping download…".into()
    };
    picker.show_feedback(Ok(status));
    picker
}

pub(super) fn edit(view: &mut View, search: bool, initial_value: Option<String>) {
    let (title, placeholder) = if search {
        ("Search public Hugging Face GGUF repositories", "Model name")
    } else {
        ("Hugging Face GGUF repository", "owner/repo[:quant]")
    };
    let dialog = crate::ui::dialog::Dialog::new(
        uuid::Uuid::new_v4(),
        UiRequest::Input {
            title: title.into(),
            placeholder: Some(placeholder.into()),
            initial_value,
            timeout: None,
        },
    );
    view.local_editor = Some((LocalEditor::LlamaHubInput { search }, dialog));
}

pub(super) fn cancel(view: &mut View, picker: &Picker) -> bool {
    if view
        .llama
        .confirmation
        .as_ref()
        .is_some_and(|(title, _)| *title == picker.title)
    {
        view.llama.back(&mut view.picker);
        return true;
    }
    if matches!(picker.title.as_str(), SEARCHING | SEARCH_RESULTS)
        && let Some(search) = view.llama.search.take()
    {
        view.picker = Some(search.parent);
        return true;
    }
    if let Some(pending) = &view.llama.pending
        && pending.title == picker.title
    {
        if let Some(download) = &pending.download {
            let parent = download_picker(&pending.title, download);
            view.llama.confirm_stop(&mut view.picker, parent);
        } else if view
            .llama
            .pending
            .take()
            .is_some_and(|pending| pending.changing)
        {
            view.append(
                "Stopped waiting for llama.cpp. The router can finish an accepted request.",
            );
        }
        return true;
    }
    false
}
