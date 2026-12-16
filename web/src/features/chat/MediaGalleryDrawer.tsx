import { useMemo, useState } from 'react';
import { ExternalLink, FileText, Image as ImageIcon, Link2, MapPin, X } from 'lucide-react';
import type { ChatMessage } from '@/core/im-client';
import { ImageMessageContent, FileMessageContent, type LightboxImageState } from '@/features/chat/MediaMessageContent';
import { formatMessageTime } from '@/features/shared/ui-utils';

type MediaTab = 'images' | 'files' | 'links';

const URL_REGEX = /https?:\/\/[^\s<>()]+/gi;

interface MediaGalleryDrawerProps {
  open: boolean;
  title: string;
  messages: readonly ChatMessage[];
  onClose: () => void;
  onJumpToMessage: (msgId: string) => void;
  onOpenLightbox: (img: LightboxImageState) => void;
}

export function MediaGalleryDrawer({
  open,
  title,
  messages,
  onClose,
  onJumpToMessage,
  onOpenLightbox,
}: MediaGalleryDrawerProps) {
  const [tab, setTab] = useState<MediaTab>('images');

  const { images, files, links } = useMemo(() => {
    const imgs: ChatMessage[] = [];
    const fls: ChatMessage[] = [];
    const lnks: Array<{ msg: ChatMessage; url: string }> = [];
    for (let i = messages.length - 1; i >= 0; i -= 1) {
      const m = messages[i];
      if (m.status === 'recalled') continue;
      if (m.msgType === 'image' && m.image) {
        imgs.push(m);
      } else if (m.msgType === 'file' && m.file) {
        fls.push(m);
      } else if (m.text) {
        const matches = m.text.match(URL_REGEX);
        if (matches) {
          for (const url of matches) {
            lnks.push({ msg: m, url });
          }
        }
      }
    }
    return { images: imgs, files: fls, links: lnks };
  }, [messages]);

  if (!open) return null;

  return (
    <aside className="flex h-full w-80 shrink-0 flex-col border-l border-slate-200/85 bg-white dark:border-slate-800/85 dark:bg-slate-900/95">
      <div className="flex h-16 shrink-0 items-center justify-between border-b border-slate-200/80 px-4 dark:border-slate-800/80">
        <div className="min-w-0">
          <h3 className="truncate text-xs font-bold">媒体与文件分类</h3>
          <p className="truncate text-[11px] text-slate-400">{title}</p>
        </div>
        <button
          type="button"
          onClick={onClose}
          className="rounded-lg p-1.5 text-slate-400 hover:bg-slate-100 dark:hover:bg-slate-800"
        >
          <X className="h-4 w-4" />
        </button>
      </div>

      <div className="grid grid-cols-3 gap-1 border-b border-slate-200/80 p-2 text-xs dark:border-slate-800/80">
        {(
          [
            { key: 'images', label: `图片 (${images.length})`, icon: ImageIcon },
            { key: 'files', label: `文件 (${files.length})`, icon: FileText },
            { key: 'links', label: `链接 (${links.length})`, icon: Link2 },
          ] as const
        ).map(({ key, label, icon: Icon }) => (
          <button
            key={key}
            type="button"
            onClick={() => setTab(key)}
            className={`inline-flex items-center justify-center gap-1 rounded-lg px-2 py-1.5 font-medium transition ${
              tab === key
                ? 'bg-indigo-600 text-white'
                : 'text-slate-600 hover:bg-slate-100 dark:text-slate-300 dark:hover:bg-slate-800'
            }`}
          >
            <Icon className="h-3.5 w-3.5" />
            <span>{label}</span>
          </button>
        ))}
      </div>

      <div className="flex-1 overflow-y-auto p-3">
        {tab === 'images' &&
          (images.length === 0 ? (
            <p className="py-10 text-center text-xs text-slate-400">当前会话暂无图片消息</p>
          ) : (
            <div className="space-y-3">
              {images.map((m) => (
                <div
                  key={m.localKey}
                  className="rounded-xl border border-slate-200/80 bg-slate-50/70 p-2 dark:border-slate-800 dark:bg-slate-950/60"
                >
                  {m.image && (
                    <ImageMessageContent
                      image={m.image}
                      isMine={false}
                      onOpenLightbox={onOpenLightbox}
                    />
                  )}
                  <div className="mt-1.5 flex items-center justify-between text-[10px] text-slate-400">
                    <span className="font-mono">
                      #{m.seq} · {formatMessageTime(m.createdAtMs)}
                    </span>
                    {m.msgId && (
                      <button
                        type="button"
                        onClick={() => onJumpToMessage(m.msgId)}
                        className="inline-flex items-center gap-0.5 text-indigo-600 hover:underline dark:text-indigo-400"
                      >
                        <MapPin className="h-3 w-3" />
                        定位
                      </button>
                    )}
                  </div>
                </div>
              ))}
            </div>
          ))}

        {tab === 'files' &&
          (files.length === 0 ? (
            <p className="py-10 text-center text-xs text-slate-400">当前会话暂无文件消息</p>
          ) : (
            <div className="space-y-2.5">
              {files.map((m) => (
                <div
                  key={m.localKey}
                  className="rounded-xl border border-slate-200/80 bg-slate-50/70 p-2.5 dark:border-slate-800 dark:bg-slate-950/60"
                >
                  {m.file && <FileMessageContent file={m.file} isMine={false} />}
                  <div className="mt-1.5 flex items-center justify-between text-[10px] text-slate-400">
                    <span className="font-mono">
                      #{m.seq} · {formatMessageTime(m.createdAtMs)}
                    </span>
                    {m.msgId && (
                      <button
                        type="button"
                        onClick={() => onJumpToMessage(m.msgId)}
                        className="inline-flex items-center gap-0.5 text-indigo-600 hover:underline dark:text-indigo-400"
                      >
                        <MapPin className="h-3 w-3" />
                        定位
                      </button>
                    )}
                  </div>
                </div>
              ))}
            </div>
          ))}

        {tab === 'links' &&
          (links.length === 0 ? (
            <p className="py-10 text-center text-xs text-slate-400">当前会话暂无外链消息</p>
          ) : (
            <div className="space-y-2">
              {links.map((entry, idx) => (
                <div
                  key={`${entry.msg.localKey}-${idx}`}
                  className="rounded-xl border border-slate-200/80 bg-slate-50/70 p-2.5 text-xs dark:border-slate-800 dark:bg-slate-950/60"
                >
                  <a
                    href={entry.url}
                    target="_blank"
                    rel="noreferrer"
                    className="inline-flex items-start gap-1 break-all font-medium text-indigo-600 hover:underline dark:text-indigo-400"
                  >
                    <ExternalLink className="mt-0.5 h-3.5 w-3.5 shrink-0" />
                    <span>{entry.url}</span>
                  </a>
                  <div className="mt-1 flex items-center justify-between text-[10px] text-slate-400">
                    <span className="font-mono">
                      #{entry.msg.seq} · {formatMessageTime(entry.msg.createdAtMs)}
                    </span>
                    {entry.msg.msgId && (
                      <button
                        type="button"
                        onClick={() => onJumpToMessage(entry.msg.msgId)}
                        className="inline-flex items-center gap-0.5 text-indigo-600 hover:underline dark:text-indigo-400"
                      >
                        <MapPin className="h-3 w-3" />
                        定位
                      </button>
                    )}
                  </div>
                </div>
              ))}
            </div>
          ))}
      </div>
    </aside>
  );
}
