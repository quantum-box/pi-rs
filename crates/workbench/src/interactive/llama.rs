use pi_rs::{Error, Result};
use tokio::sync::oneshot::{self, error::TryRecvError};

use super::{Item, Picker, Selection, View};
use crate::{
    Cli,
    operation_models::{LlamaRouter, LlamaRouterAction, LlamaRouterCatalog},
};

#[derive(Default)]
pub(super) struct Manager {
    router: Option<LlamaRouter>,
    pending: Option<Pending>,
    confirmation: Option<(String, Picker)>,
}

struct Pending {
    title: String,
    changing: bool,
    receiver: oneshot::Receiver<Result<(LlamaRouter, LlamaRouterCatalog)>>,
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
        *picker = Some(Picker::new(
            &title,
            vec![
                Item {
                    label: "Cancel".into(),
                    selection: Selection::CancelLlamaChange,
                },
                Item {
                    label: approve.into(),
                    selection: Selection::ConfirmLlamaChange { action, id },
                },
            ],
        ));
        self.confirmation = Some((title, catalog));
    }

    pub(super) fn back(&mut self, picker: &mut Option<Picker>) {
        *picker = self.confirmation.take().map(|(_, parent)| parent);
    }

    pub(super) fn start(
        &mut self,
        args: &Cli,
        picker: &mut Option<Picker>,
        change: Option<(LlamaRouterAction, String)>,
    ) {
        self.confirmation = None;
        let changing = change.is_some();
        let title = match &change {
            Some((LlamaRouterAction::Load, id)) => format!("Loading {id}…"),
            Some((LlamaRouterAction::Unload, id)) => format!("Unloading {id}…"),
            None => "Reading llama.cpp router catalog…".into(),
        };
        let mut pending_picker = Picker::new(&title, Vec::new());
        if changing {
            pending_picker.show_feedback(Ok(
                "Closing this view stops waiting. The router can finish an accepted request."
                    .into(),
            ));
        }
        *picker = Some(pending_picker);

        let args = args.clone();
        let router = self.router.clone();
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
                let work = async {
                    let router = match router {
                        Some(router) => router,
                        None => LlamaRouter::configured(&args)?,
                    };
                    let change = change.as_ref().map(|(action, id)| (*action, id.as_str()));
                    let catalog = router.catalog(&args, change).await?;
                    Ok((router, catalog))
                };
                tokio::select! {
                    biased;
                    () = sender.closed() => {}
                    result = work => { let _ = sender.send(result); }
                }
            });
        });
        self.pending = Some(Pending {
            title,
            changing,
            receiver,
        });
    }

    pub(super) fn poll(&mut self, picker: &mut Option<Picker>) -> bool {
        if let Some((title, _)) = &self.confirmation
            && picker.as_ref().is_none_or(|picker| picker.title != *title)
        {
            self.confirmation = None;
        }
        let Some(pending) = &mut self.pending else {
            return false;
        };
        if picker
            .as_ref()
            .is_none_or(|picker| picker.title != pending.title)
        {
            self.pending = None;
            return false;
        }
        let result = match pending.receiver.try_recv() {
            Ok(result) => result,
            Err(TryRecvError::Empty) => return false,
            Err(TryRecvError::Closed) => {
                Err(Error::Model("llama.cpp router request stopped".into()))
            }
        };
        self.pending = None;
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
        let mut catalog = Picker::new("llama.cpp router status", items);
        if let Some(feedback) = feedback {
            catalog.show_feedback(feedback);
        }
        *picker = Some(catalog);
        true
    }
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
    if view
        .llama
        .pending
        .as_ref()
        .is_some_and(|pending| pending.title == picker.title)
    {
        if view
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
