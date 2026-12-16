# Browser SDK model demo

This experimental demo offers a chat UI built with AI Elements and runs the pi-rs `AgentSession` as WebAssembly and a Qwen3
model in a browser Web Worker using WebGPU. Choose 0.6B (Transformers.js) or
1.7B (WebLLM). The model can request the side-effect-free `add_numbers` tool;
pi executes the call in WASM and returns the result to the model. The UI shows
the call and its result. Model output is displayed after generation completes.

From the repository root, install Rust 1.89, its `wasm32-unknown-unknown`
target, Node.js 22+, and wasm-bindgen-cli 0.2.130, then run:

```sh
bash examples/browser-preview/build.sh
python3 -m http.server 8768 --bind 127.0.0.1 --directory examples/browser-preview/dist
```

Open http://127.0.0.1:8768/ in a WebGPU-capable browser. On first use the demo
loads JavaScript runtimes from jsDelivr and model files from Hugging Face or
WebLLM's model library; downloads can exceed 1 GB. Browser caching, storage
quotas, GPU support, memory requirements, and speed vary. Those third-party
scripts execute in the model worker and can access the conversation passed to
it. Do not use sensitive data unless you trust those dependencies. Subsequent
inference runs in the browser. This is an experiment, not a general-purpose
coding agent: its only built-in demo tool adds two numbers; filesystem and
shell access are not provided.

The preview also contains optional Tachyon Model Gateway and localhost Ollama
adapters. Tachyon requires the user's token and tenant access; the Ollama path
may require browser and server origin permissions. Credentials are kept in page
memory and are not included in the session journal. The preview installs each
connection as a Fetch adapter on its own WASM session.

## OpenAI API

Choose OpenAI in the connection settings, enter your existing API key in the
password field, and select a model (default `gpt-6.1-terra`). Requests go directly
from the browser to `https://api.openai.com/v1/responses`; API charges
apply. The key stays in page memory and is cleared on navigation or reload.
Conversation history is stored in browser local storage, without the key.
The OpenAI session includes the `add_numbers` demonstration tool. Ask the
agent to add two numbers using the tool to inspect its call and result.

For a vision-capable OpenAI model, use **画像を添付** to send images with or
without text. The preview accepts up to two PNG, JPEG, or WebP files per
prompt, each up to 1 MiB. Images are sent to the OpenAI Responses API and
stored with the conversation in browser localStorage. The browser-local,
Ollama, and Tachyon demo connections accept text.

The UI uses React, Vite, Tailwind and installed AI Elements components. To
rebuild the UI after editing it, run `npm ci && npm run build` in this directory.
`build.sh` builds both the UI and the browser SDK from the repository root.
It builds the preview SDK in release mode and checks every output file against
the Cloudflare Pages 25 MiB per-file limit. For each WASM file, the build log
shows its relative path, size in bytes and the limit. CI also exercises the generated
SDK in Chrome. Set `PI_PREVIEW_USE_EXISTING_TOOLCHAIN=1` to use an already
installed Rust 1.89.0, WASM target, and wasm-bindgen-cli 0.2.130.
CI also opens the built preview in Chrome to exercise the browser-model worker
with stubbed runtimes and send an image to a mocked OpenAI endpoint. These
checks require no GPU, model download, or API key.
