import { useEffect, useState } from 'react';
import {
  Download,
  File,
  FileArchive,
  FileCode2,
  FileSpreadsheet,
  FileText,
  Image as ImageIcon,
  Loader2,
  Maximize2,
  RefreshCw,
  X,
} from 'lucide-react';
import type { FileMediaPayload, ImageMediaPayload } from '@/core/im-client';
import { getCachedMediaDownloadUrl } from '@/core/runtime';
import { formatFileSize } from '@/features/shared/ui-utils';

export interface LightboxImageState {
  readonly url: string;
  readonly width: number;
  readonly height: number;
  readonly mimeType: string;
  readonly sizeBytes: number;
  readonly mediaId: string;
}

interface ImageMessageContentProps {
  image: ImageMediaPayload;
  isMine: boolean;
  onOpenLightbox: (img: LightboxImageState) => void;
}

export function ImageMessageContent({
  image,
  isMine,
  onOpenLightbox,
}: ImageMessageContentProps) {
  const [url, setUrl] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [reloadSeq, setReloadSeq] = useState(0);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    setError(null);

    void getCachedMediaDownloadUrl(image.mediaId)
      .then((signedUrl) => {
        if (!cancelled) {
          setUrl(signedUrl);
          setLoading(false);
        }
      })
      .catch((err) => {
        if (!cancelled) {
          setError(err instanceof Error ? err.message : '图片加载失败');
          setLoading(false);
        }
      });

    return () => {
      cancelled = true;
    };
  }, [image.mediaId, reloadSeq]);

  const aspectRatio =
    image.width > 0 && image.height > 0
      ? Math.max(0.5, Math.min(2.2, image.width / image.height))
      : undefined;

  if (loading) {
    return (
      <div
        className={`flex h-40 w-52 flex-col items-center justify-center gap-2 rounded-xl ${
          isMine
            ? 'bg-white/15 text-white/80'
            : 'bg-slate-100 text-slate-400 dark:bg-slate-800 dark:text-slate-500'
        }`}
        style={aspectRatio ? { aspectRatio: String(aspectRatio) } : undefined}
      >
        <Loader2 className="h-5 w-5 animate-spin" />
        <span className="text-[11px]">加载图片中...</span>
      </div>
    );
  }

  if (error || !url) {
    return (
      <div
        className={`flex w-52 flex-col items-center justify-center gap-2 rounded-xl px-4 py-5 text-center ${
          isMine
            ? 'bg-white/15 text-white/90'
            : 'bg-slate-100 text-slate-600 dark:bg-slate-800 dark:text-slate-300'
        }`}
      >
        <ImageIcon className="h-6 w-6 opacity-70" />
        <span className="text-[11px]">{error || '图片暂不可用'}</span>
        <button
          type="button"
          onClick={() => setReloadSeq((n) => n + 1)}
          className={`inline-flex items-center gap-1 rounded-lg px-2.5 py-1 text-[11px] font-medium transition ${
            isMine
              ? 'bg-white/20 hover:bg-white/30'
              : 'bg-white text-slate-700 shadow-2xs hover:bg-slate-50 dark:bg-slate-700 dark:text-slate-100'
          }`}
        >
          <RefreshCw className="h-3 w-3" />
          重新加载
        </button>
      </div>
    );
  }

  return (
    <button
      type="button"
      onClick={() =>
        onOpenLightbox({
          url,
          width: image.width,
          height: image.height,
          mimeType: image.mimeType,
          sizeBytes: image.sizeBytes,
          mediaId: image.mediaId,
        })
      }
      className="group/img relative block overflow-hidden rounded-xl focus:outline-none focus:ring-2 focus:ring-indigo-400"
      title="点击全屏预览图片"
    >
      <img
        src={url}
        alt="图片消息"
        loading="lazy"
        className="max-h-64 max-w-[260px] rounded-xl object-cover transition duration-200 group-hover/img:scale-[1.02]"
      />
      <div className="pointer-events-none absolute inset-0 flex items-end justify-between bg-gradient-to-t from-slate-950/55 via-transparent to-transparent p-2 opacity-0 transition group-hover/img:opacity-100">
        <span className="rounded-md bg-slate-950/60 px-1.5 py-0.5 font-mono text-[10px] text-white backdrop-blur-xs">
          {image.width > 0 && image.height > 0 ? `${image.width}×${image.height}` : formatFileSize(image.sizeBytes)}
        </span>
        <span className="inline-flex h-6 w-6 items-center justify-center rounded-lg bg-slate-950/60 text-white backdrop-blur-xs">
          <Maximize2 className="h-3.5 w-3.5" />
        </span>
      </div>
    </button>
  );
}

function getFileIcon(fileName: string, mimeType: string) {
  const lower = `${fileName} ${mimeType}`.toLowerCase();
  if (lower.includes('zip') || lower.includes('tar') || lower.includes('gz') || lower.includes('rar')) {
    return FileArchive;
  }
  if (lower.includes('csv') || lower.includes('sheet') || lower.includes('xls')) {
    return FileSpreadsheet;
  }
  if (
    lower.includes('json') ||
    lower.includes('ts') ||
    lower.includes('js') ||
    lower.includes('go') ||
    lower.includes('py') ||
    lower.includes('code')
  ) {
    return FileCode2;
  }
  if (lower.includes('pdf') || lower.includes('doc') || lower.includes('text') || lower.includes('md')) {
    return FileText;
  }
  return File;
}

interface FileMessageContentProps {
  file: FileMediaPayload;
  isMine: boolean;
}

export function FileMessageContent({ file, isMine }: FileMessageContentProps) {
  const [downloading, setDownloading] = useState(false);
  const [downloadError, setDownloadError] = useState<string | null>(null);
  const Icon = getFileIcon(file.fileName, file.mimeType);

  const handleDownload = async () => {
    if (downloading) return;
    setDownloading(true);
    setDownloadError(null);
    try {
      const signedUrl = await getCachedMediaDownloadUrl(file.mediaId);
      const anchor = document.createElement('a');
      anchor.href = signedUrl;
      anchor.download = file.fileName || 'download';
      anchor.target = '_blank';
      anchor.rel = 'noopener noreferrer';
      document.body.appendChild(anchor);
      anchor.click();
      document.body.removeChild(anchor);
    } catch (err) {
      setDownloadError(err instanceof Error ? err.message : '获取下载链接失败');
    } finally {
      setDownloading(false);
    }
  };

  return (
    <div className="min-w-[220px] max-w-[300px]">
      <div className="flex items-center gap-3">
        <div
          className={`flex h-11 w-11 shrink-0 items-center justify-center rounded-xl ${
            isMine
              ? 'bg-white/20 text-white'
              : 'bg-indigo-50 text-indigo-600 dark:bg-indigo-950/60 dark:text-indigo-300'
          }`}
        >
          <Icon className="h-5 w-5" />
        </div>

        <div className="min-w-0 flex-1">
          <p className="truncate text-sm font-semibold" title={file.fileName}>
            {file.fileName}
          </p>
          <div
            className={`mt-0.5 flex items-center gap-1.5 font-mono text-[11px] ${
              isMine ? 'text-indigo-100/90' : 'text-slate-500 dark:text-slate-400'
            }`}
          >
            <span>{formatFileSize(file.sizeBytes)}</span>
            {file.mimeType && (
              <>
                <span className="opacity-50">·</span>
                <span className="truncate">{file.mimeType.split('/').pop()}</span>
              </>
            )}
          </div>
        </div>

        <button
          type="button"
          onClick={() => void handleDownload()}
          disabled={downloading}
          className={`inline-flex h-9 w-9 shrink-0 items-center justify-center rounded-xl transition disabled:opacity-50 ${
            isMine
              ? 'bg-white/20 text-white hover:bg-white/30'
              : 'border border-slate-200 bg-slate-50 text-slate-600 hover:border-indigo-300 hover:bg-indigo-50 hover:text-indigo-600 dark:border-slate-700 dark:bg-slate-800 dark:text-slate-200 dark:hover:border-indigo-600 dark:hover:bg-indigo-950/60'
          }`}
          title="下载文件"
        >
          {downloading ? (
            <Loader2 className="h-4 w-4 animate-spin" />
          ) : (
            <Download className="h-4 w-4" />
          )}
        </button>
      </div>

      {downloadError && (
        <p
          className={`mt-1.5 text-[11px] ${
            isMine ? 'text-rose-200' : 'text-rose-600 dark:text-rose-400'
          }`}
        >
          {downloadError}
        </p>
      )}
    </div>
  );
}

interface ImageLightboxProps {
  image: LightboxImageState | null;
  onClose: () => void;
}

export function ImageLightbox({ image, onClose }: ImageLightboxProps) {
  useEffect(() => {
    if (!image) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.preventDefault();
        onClose();
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [image, onClose]);

  if (!image) {
    return null;
  }

  return (
    <div
      className="fixed inset-0 z-50 flex flex-col items-center justify-center bg-slate-950/88 p-6 backdrop-blur-md"
      onClick={onClose}
      role="dialog"
      aria-modal="true"
      aria-label="图片全屏预览"
    >
      <div
        className="absolute top-4 right-5 left-5 flex items-center justify-between"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-center gap-2 rounded-full bg-white/10 px-3 py-1.5 font-mono text-xs text-white/90 backdrop-blur-xs">
          {image.width > 0 && image.height > 0 && (
            <span>
              {image.width} × {image.height}
            </span>
          )}
          {image.sizeBytes > 0 && (
            <>
              {image.width > 0 && <span className="opacity-50">·</span>}
              <span>{formatFileSize(image.sizeBytes)}</span>
            </>
          )}
          {image.mimeType && (
            <>
              <span className="opacity-50">·</span>
              <span>{image.mimeType}</span>
            </>
          )}
        </div>

        <div className="flex items-center gap-2">
          <a
            href={image.url}
            download={`image-${image.mediaId}`}
            target="_blank"
            rel="noopener noreferrer"
            className="inline-flex items-center gap-1.5 rounded-xl bg-white/15 px-3 py-1.5 text-xs font-medium text-white transition hover:bg-white/25"
          >
            <Download className="h-3.5 w-3.5" />
            原图下载
          </a>
          <button
            type="button"
            onClick={onClose}
            className="inline-flex h-9 w-9 items-center justify-center rounded-xl bg-white/15 text-white transition hover:bg-white/25"
            title="关闭预览 (ESC)"
          >
            <X className="h-5 w-5" />
          </button>
        </div>
      </div>

      <img
        src={image.url}
        alt="全屏图片预览"
        onClick={(e) => e.stopPropagation()}
        className="max-h-[82vh] max-w-[90vw] rounded-2xl object-contain shadow-2xl"
      />
    </div>
  );
}
