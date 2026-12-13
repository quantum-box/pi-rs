import React, {useEffect, useRef, useState} from 'react';
import {createRoot} from 'react-dom/client';
import {Activity, ArrowUpRight, Bot, Braces, Cpu, KeyRound, LoaderCircle, PanelLeftClose, Paperclip, RotateCcw, Settings2, Sparkles, X} from 'lucide-react';
import {Conversation, ConversationContent, ConversationEmptyState, ConversationScrollButton} from '@/components/ai-elements/conversation';
import {Message, MessageContent, MessageResponse} from '@/components/ai-elements/message';
import {
  PromptInput, PromptInputButton, PromptInputFooter, PromptInputHeader, PromptInputSubmit,
  PromptInputTextarea, usePromptInputAttachments, type PromptInputMessage,
} from '@/components/ai-elements/prompt-input';
import {TooltipProvider} from '@/components/ui/tooltip';
import {createGatewayFetch, OPENAI_IMAGE_TYPES, openAIImageUrl} from '../tachyon-gateway.mjs';
import './index.css';

type BrowserImage = { mimeType: string; data: string };
type ChatMessage = {role:string;content:string;images?:BrowserImage[];call_id?:string;calls?:{id:string;name:string;arguments:string}[]};
type Session = {
  messages(): string;
  prompt(text: string): Promise<string>;
  prompt_with_images(text: string, images: BrowserImage[]): Promise<string>;
  cancel(): void;
  close(): Promise<void>;
  free(): void;
};
type Provider = 'openai'|'browser'|'ollama'|'tachyon';
type ActiveSession = { handle: Session; provider: Provider };
const labels:Record<Provider,string> = {openai:'OpenAI',browser:'ブラウザ内 / Qwen3',ollama:'ローカル / Ollama',tachyon:'Tachyon Gateway'};

const MAX_IMAGE_FILES = 2;
const MAX_IMAGE_FILE_BYTES = 1024 * 1024;

function ComposerControls({ draft, ready, busy, preparing, canAttach, onCancel }: {
  draft: string;
  ready: boolean;
  busy: boolean;
  preparing: boolean;
  canAttach: boolean;
  onCancel: () => void;
}) {
  const { files, remove, openFileDialog } = usePromptInputAttachments();
  return <>
    {files.length > 0 && <PromptInputHeader className="draft-images">
      {files.map(file => <div key={file.id} className="draft-image">
        <img src={file.url} alt={file.filename || '添付画像'} />
        <PromptInputButton
          size="icon-sm"
          aria-label={`${file.filename || '添付画像'}を削除`}
          disabled={busy || preparing}
          onClick={() => remove(file.id)}
        ><X size={14} /></PromptInputButton>
      </div>)}
    </PromptInputHeader>}
    <PromptInputFooter>
      <div className="composer-tools">
        {canAttach && <PromptInputButton tooltip="画像を添付" aria-label="画像を添付"
          disabled={!ready || busy || preparing} onClick={openFileDialog}><Paperclip size={16} /></PromptInputButton>}
        <span className="composer-note">Enter で送信 · Shift + Enter で改行</span>
      </div>
      <PromptInputSubmit status={busy ? 'streaming' : 'ready'} onStop={onCancel}
        disabled={!ready || preparing || (!busy && !draft.trim() && files.length === 0)} aria-label={busy ? 'キャンセル' : '送信'} />
    </PromptInputFooter>
  </>;
}
function App() {
 const [provider,setProvider] = useState<Provider>('openai'), [apiKey,setApiKey] = useState(''), [token,setToken] = useState(''), [model,setModel] = useState('gpt-6.1-terra'), [localModel,setLocalModel] = useState('qwen2.5:7b'), [browserModel,setBrowserModel] = useState('1.7b');
 const [messages,setMessages] = useState<ChatMessage[]>([]), [draft,setDraft] = useState(''), [status,setStatus] = useState('WASM を読み込み中'), [busy,setBusy] = useState(false), [ready,setReady] = useState(false), [settings,setSettings] = useState(true), [stream,setStream] = useState('');
 const [opening, setOpening] = useState(false);
 const [preparing, setPreparing] = useState(false);
 const preparingPrompt = useRef(false);
 const session = useRef<ActiveSession|null>(null), sdk = useRef<any>(null), config = useRef({apiKey,token,model,localModel,browserModel}), gatewayError = useRef('');
 const sessionOperation = useRef(false);
 const gatewayFetches = useRef(new Map<Provider, typeof fetch>());
 config.current = {apiKey,token,model,localModel,browserModel};
 const refresh = (handle: Session) => setMessages(JSON.parse(handle.messages()));
 function preparePrompt(active: boolean) {
  preparingPrompt.current = active;
  setPreparing(active);
 }
 function updateDraft(text: string) {
  if (!preparingPrompt.current && !sessionOperation.current) setDraft(text);
 }
 useEffect(() => {
  let disposed=false;
  const clear=()=>{setApiKey('');setToken('')}; window.addEventListener('pagehide',clear);
  (async()=>{try {const url='/pkg/pi_rs_browser_sdk.js'; const module=await import(/* @vite-ignore */ url); await module.default(); if(!disposed){sdk.current=module; await open('openai');}} catch {setStatus('WASM を読み込めませんでした。サーバーとビルドを確認してください。')}})();
  return ()=>{disposed=true;window.removeEventListener('pagehide',clear)};
 },[]);
 async function open(next:Provider) {
  if (sessionOperation.current || preparingPrompt.current) return;
  sessionOperation.current = true;
  setOpening(true);
  setReady(false); setStatus('セッションを開いています');
  try {
   const previous = session.current;
   if (previous) {
    await previous.handle.close();
    previous.handle.free();
    session.current = null;
   }
   const name=next==='browser'?'browser-qwen-v2':next==='openai'?'openai-preview-v1':next==='ollama'?'ollama-preview-v1':'tachyon-luna-v1';
   let gatewayFetch = gatewayFetches.current.get(next);
   if (!gatewayFetch) {
    gatewayFetch = createGatewayFetch({
      origin: location.origin,
      fetchImpl: window.fetch.bind(window),
      getProvider: () => next,
      getToken: () => config.current.token,
      getOpenAIKey: () => config.current.apiKey,
      getOpenAIModel: () => config.current.model,
      getLocalModel: () => config.current.localModel,
      getBrowserModel: () => config.current.browserModel,
      onError: message => { gatewayError.current = message; },
      onProgress: progress => setStatus(`モデルを読み込み中 ${Math.round(progress)}%`),
      onDelta: delta => setStream(previous => previous + delta),
    });
    gatewayFetches.current.set(next, gatewayFetch);
   }
   const openSession = next === 'browser' || next === 'openai'
     ? sdk.current.BrowserSession.open_demo_with_fetch
     : sdk.current.BrowserSession.open_with_fetch;
   const handle: Session = await openSession(name, location.origin + '/demo-gateway', next, '', 600000, gatewayFetch);
   session.current = { handle, provider: next };
   setProvider(next);
   refresh(handle);setStatus('準備完了');setReady(true);
  } catch {
   setStatus('セッションを開けません。別のタブで同じ会話が開いていないか確認してください。');
  } finally {
   sessionOperation.current = false;
   setOpening(false);
  }
 }
 function rejectPrompt(message: string): never {
  setStatus(message);
  throw new Error(message);
 }
 async function run({ text, files }: PromptInputMessage, expected: Session | undefined) {
  const active = session.current;
  text = text.trim();
  if (!active || active.handle !== expected || sessionOperation.current) throw new Error('Session changed');
  if (!text && files.length === 0) return;
  const { handle, provider } = active;
  if (files.length > 0 && provider !== 'openai') rejectPrompt('画像の添付は OpenAI 接続で利用できます。');
  if (provider === 'openai' && !apiKey.trim()) {
   setSettings(true);
   rejectPrompt('OpenAI API キーを入力してください');
  }
  if (provider === 'openai' && !model.trim()) {
   setSettings(true);
   rejectPrompt('モデル名を入力してください');
  }
  if (provider === 'tachyon' && !token.trim()) {
   setSettings(true);
   rejectPrompt('Tachyon トークンを入力してください');
  }
  if (provider === 'ollama' && !localModel.trim()) {
   setSettings(true);
   rejectPrompt('モデル名を入力してください');
  }
  const images = files.map(({ mediaType: mimeType, url }) => {
   const prefix = `data:${mimeType};base64,`;
   const image = { mimeType, data: url.slice(prefix.length) };
   if (openAIImageUrl(image) !== url) {
    rejectPrompt('添付画像を読み込めません。PNG、JPEG、WebP の画像を選び直してください。');
   }
   return image;
  });

  sessionOperation.current = true;
  gatewayError.current = '';
  setDraft('');
  setBusy(true);
  setStream('');
  const hasImages = images.length > 0;
  const userMessage = hasImages ? { role: 'user_with_images', content: text, images } : { role: 'user', content: text };
  setMessages(previous => [...previous, userMessage]);
  setStatus('エージェントが考えています');
  try {
   await (hasImages ? handle.prompt_with_images(text, images) : handle.prompt(text));
   refresh(handle);
   setStatus('完了');
  } catch {
   refresh(handle);
   setStatus(gatewayError.current || '中断またはエラーが発生しました');
  } finally {
   sessionOperation.current = false;
   setBusy(false);
   setStream('');
  }
 }
 const canAttach = provider === 'openai';
 const composeFor = session.current?.handle;
 return <div className="app-shell"><aside className="sidebar"><div className="brand"><div className="brand-mark">π</div><div><strong>pi-rs</strong><small>BROWSER AGENT</small></div></div><div className="side-label">WORKSPACE</div><div className="active-nav"><Sparkles size={16}/> エージェント <span>01</span></div><div className="side-info"><div className="side-info-icon"><Cpu size={16}/></div><strong>ブラウザで実行中</strong><p>Rust / WASM の AgentSession がこのタブで動作します。</p><span><i/> WASM HARNESS</span></div><div className="side-bottom"><span>EXPERIMENTAL PREVIEW</span><span>v0.1</span></div></aside>
 <main className="main-panel"><header className="topbar"><div className="crumb"><span>Workspace</span><span className="slash">/</span><b>エージェント</b></div><div className="top-actions"><span className="online"><i/> {ready?'接続準備完了':'準備中'}</span><button className="icon-button" onClick={()=>setSettings(!settings)} aria-label="接続設定"><Settings2 size={18}/></button></div></header>
 <div className="workspace"><section className="chat"><div className="chat-heading"><div><div className="eyebrow"><span/> AGENT SESSION</div><h1>何をお手伝いしましょう？</h1><p>ブラウザの中で動く、あなたの AI エージェント。</p></div><button className="ghost-button" onClick={()=>open(provider)} disabled={busy||opening||preparing||!sdk.current}><RotateCcw size={15}/> 会話を再読み込み</button></div>
 <div className="chat-surface"><div className="conversation-label"><span>CONVERSATION</span><span><Activity size={13}/> {labels[provider]}</span></div><Conversation className="conversation"><ConversationContent className="conversation-content">{messages.length===0?<ConversationEmptyState className="empty" icon={<div className="empty-icon"><Sparkles size={22}/></div>} title="会話を始めましょう" description="質問を入力するか、下の例から試してください。"/>:messages.map((m,i)=>{
  const from = m.role === 'user_with_images' ? 'user' : m.role;
  return <React.Fragment key={i}>
   {(from === 'user' || from === 'assistant') && (m.content || m.images?.length) ? <Message from={from} className="chat-message">
     <div className={'avatar ' + from}>{from === 'user' ? 'U' : 'π'}</div>
     <div className="message-wrap">
       <div className="message-name">{from === 'user' ? 'あなた' : 'pi-rs'} {from === 'assistant' && <span>AGENT</span>}</div>
       <MessageContent className="message-content">
         {!!m.images?.length && <div className="message-images">
           {m.images.map((image, index) => {
             const src = openAIImageUrl(image);
             return src ? <img key={index} src={src} alt={`添付画像 ${index + 1}`} /> : null;
           })}
         </div>}
         {m.content && <MessageResponse>{m.content}</MessageResponse>}
       </MessageContent>
     </div>
   </Message> : null}{m.calls?.map(c=><details className="tool-card" key={c.id}><summary><Braces size={15}/> {c.name}<span>ツール呼び出し</span></summary><pre>{c.arguments}</pre></details>)}{m.role==='tool'&&<div className="tool-result"><span>↳ ツール結果</span> {m.content}</div>}</React.Fragment>
 })}{busy&&<div className="thinking"><LoaderCircle className="spin" size={15}/>{stream||status}</div>}</ConversationContent><ConversationScrollButton/></Conversation>
 {messages.length===0&&<div className="suggestions"><button disabled={preparing || busy} onClick={()=>updateDraft('add_numbers ツールを使って 24 と 18 を足してください。')}> <Braces size={16}/> ツールで計算する <ArrowUpRight size={14}/></button><button disabled={preparing || busy} onClick={()=>updateDraft('Rust の所有権について簡潔に教えてください。')}><Sparkles size={16}/> Rust について聞く <ArrowUpRight size={14}/></button></div>}
 <div className="composer">
   <PromptInput
     key={provider}
     accept={OPENAI_IMAGE_TYPES.join(',')}
     multiple={canAttach}
     maxFiles={canAttach ? MAX_IMAGE_FILES : 0}
     maxFileSize={MAX_IMAGE_FILE_BYTES}
     onError={({ code }) => {
       if (busy || opening || preparing) return;
       if (!canAttach) setStatus('画像の添付は OpenAI 接続で利用できます。');
       else if (code === 'accept') setStatus('PNG、JPEG、WebP の画像を選択してください。');
       else setStatus('画像は1枚につき1 MiBまで、最大2枚添付できます。');
     }}
     onPreparingChange={preparePrompt}
     onSubmit={prompt => run(prompt, composeFor)}
   >
     <PromptInputTextarea value={draft} onChange={e=>updateDraft(e.currentTarget.value)} placeholder="メッセージを入力..." aria-label="メッセージ" disabled={!ready||busy||preparing}/>
     <ComposerControls draft={draft} ready={ready} busy={busy} preparing={preparing} canAttach={canAttach}
       onCancel={() => session.current?.handle.cancel()} />
   </PromptInput>
   <div className="footer-note"><span role="status"><i/> {status}</span><span>会話はこのブラウザに保存されます</span></div>
 </div></div></section>
 {settings&&<aside className="settings"><div className="settings-head"><div><div className="eyebrow">CONFIGURATION</div><h2>接続設定</h2></div><button className="icon-button" onClick={()=>setSettings(false)} aria-label="設定を閉じる"><PanelLeftClose size={17}/></button></div><p className="settings-desc">モデルの接続先と認証情報を設定します。</p><label>プロバイダー<select value={provider} disabled={busy||opening||preparing||!sdk.current} onChange={e=>open(e.target.value as Provider)}>{Object.entries(labels).map(([k,v])=><option key={k} value={k}>{v}</option>)}</select></label>{provider==='openai'&&<><label>API キー<div className="input-wrap"><KeyRound size={15}/><input type="password" autoComplete="off" spellCheck={false} placeholder="sk-..." value={apiKey} onChange={e=>setApiKey(e.target.value)} disabled={busy||preparing}/></div></label><label>モデル<input value={model} onChange={e=>setModel(e.target.value)} disabled={busy||preparing}/></label><p className="field-hint">キーはページのメモリ内でのみ使用し、OpenAI API に直接送信します。API 利用料が発生します。</p></>}{provider==='tachyon'&&<label>アクセストークン<input type="password" autoComplete="off" value={token} onChange={e=>setToken(e.target.value)} disabled={busy||preparing}/></label>}{provider==='ollama'&&<label>モデル<input value={localModel} onChange={e=>setLocalModel(e.target.value)} disabled={busy||preparing}/></label>}{provider==='browser'&&<><label>モデル<select value={browserModel} onChange={e=>setBrowserModel(e.target.value)} disabled={busy||preparing}><option value="1.7b">Qwen3 1.7B · WebLLM</option><option value="0.6b">Qwen3 0.6B · Transformers.js</option></select></label><p className="field-hint">初回はモデルのダウンロードと WebGPU が必要です。</p></>}<div className="setting-divider"/><div className="capability"><div className="capability-icon"><Bot size={17}/></div><div><strong>エージェントの機能</strong><p>このデモでは add_numbers ツールを WASM 内で実行します。</p></div></div><div className="setting-divider"/><div className="runtime"><span>RUNTIME</span><b>Rust + WebAssembly</b><span>SESSION STORAGE</span><b>このブラウザ</b></div></aside>}</div></main></div>
}

createRoot(document.getElementById('root')!).render(<TooltipProvider><App/></TooltipProvider>);
