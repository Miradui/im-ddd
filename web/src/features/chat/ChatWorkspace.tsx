import { useEffect, useState } from 'react';
import { selectConversation } from '@/core/runtime';
import { ChatPanel } from '@/features/chat/ChatPanel';
import { ConversationSidebar } from '@/features/chat/ConversationSidebar';
import { KickedModal } from '@/features/chat/KickedModal';
import { MediaGalleryDrawer } from '@/features/chat/MediaGalleryDrawer';
import { ImageLightbox, type LightboxImageState } from '@/features/chat/MediaMessageContent';
import { UserProfileModal } from '@/features/contacts/UserProfileModal';
import { DevToolsDrawer } from '@/features/devtools/DevToolsDrawer';
import { GroupDrawer } from '@/features/groups/GroupDrawer';
import { SearchModal } from '@/features/search/SearchModal';
import { SettingsModal } from '@/features/settings/SettingsModal';
import { useConversationStore } from '@/stores/conversationStore';
import { useMessageStore } from '@/stores/messageStore';

const EMPTY_MESSAGES: never[] = [];

interface ChatWorkspaceProps {
  darkMode: boolean;
  onToggleDarkMode: () => void;
}

export function ChatWorkspace({ darkMode, onToggleDarkMode }: ChatWorkspaceProps) {
  // 桌面宽屏默认保留 DevTools 抽屉（兼容 M5 自动化测试），小屏默认进入纯净聊天视图
  const [devToolsOpen, setDevToolsOpen] = useState<boolean>(() => {
    if (typeof window === 'undefined') return true;
    return window.innerWidth >= 1024;
  });
  const [groupDrawerOpen, setGroupDrawerOpen] = useState(false);
  const [mediaDrawerOpen, setMediaDrawerOpen] = useState(false);
  const [searchOpen, setSearchOpen] = useState(false);
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [profileModalUid, setProfileModalUid] = useState<string | null>(null);
  const [galleryLightbox, setGalleryLightbox] = useState<LightboxImageState | null>(null);
  const [mobileShowChat, setMobileShowChat] = useState(false);

  const activeConversationId = useConversationStore((s) => s.activeConversationId);
  const activeConv = useConversationStore((s) =>
    s.activeConversationId ? s.conversations[s.activeConversationId] : undefined,
  );
  const activeGroupId = activeConv?.convType === 'group' ? activeConv.peerId : null;
  const activeMessages = useMessageStore((s) =>
    activeConversationId ? (s.byConversation[activeConversationId] ?? EMPTY_MESSAGES) : EMPTY_MESSAGES,
  );
  const setHighlightedMsgId = useMessageStore((s) => s.setHighlightedMsgId);

  useEffect(() => {
    if (!activeGroupId) {
      setGroupDrawerOpen(false);
    }
  }, [activeGroupId]);

  useEffect(() => {
    if (!activeConversationId) {
      setMediaDrawerOpen(false);
      setMobileShowChat(false);
    }
  }, [activeConversationId]);

  useEffect(() => {
    const handleGlobalKeyDown = (e: KeyboardEvent) => {
      const mod = e.metaKey || e.ctrlKey;
      const lowerKey = e.key.toLowerCase();

      if (mod && lowerKey === 'k') {
        e.preventDefault();
        setSearchOpen((prev) => !prev);
        return;
      }
      if (mod && e.key === '/') {
        e.preventDefault();
        setSettingsOpen((prev) => !prev);
        return;
      }
      if (mod && e.shiftKey && lowerKey === 'd') {
        e.preventDefault();
        setDevToolsOpen((prev) => !prev);
        return;
      }
      if (e.altKey && (e.key === 'ArrowUp' || e.key === 'ArrowDown')) {
        const { orderedIds, activeConversationId: curId } = useConversationStore.getState();
        if (orderedIds.length === 0) return;
        e.preventDefault();
        const curIdx = curId ? orderedIds.indexOf(curId) : -1;
        const delta = e.key === 'ArrowDown' ? 1 : -1;
        const nextIdx =
          curIdx < 0
            ? 0
            : (curIdx + delta + orderedIds.length) % orderedIds.length;
        const nextId = orderedIds[nextIdx];
        if (nextId) {
          void selectConversation(nextId);
        }
      }
    };
    window.addEventListener('keydown', handleGlobalKeyDown);
    return () => window.removeEventListener('keydown', handleGlobalKeyDown);
  }, []);

  const handleToggleGroupDrawer = () => {
    setGroupDrawerOpen((prev) => {
      const next = !prev;
      if (next) setMediaDrawerOpen(false);
      return next;
    });
  };

  const handleToggleMediaDrawer = () => {
    setMediaDrawerOpen((prev) => {
      const next = !prev;
      if (next) setGroupDrawerOpen(false);
      return next;
    });
  };

  return (
    <div className="flex h-screen w-screen overflow-hidden bg-slate-50 text-slate-900 dark:bg-slate-950 dark:text-slate-100">
      <ConversationSidebar
        darkMode={darkMode}
        onToggleDarkMode={onToggleDarkMode}
        onOpenSearch={() => setSearchOpen(true)}
        onOpenSettings={() => setSettingsOpen(true)}
        onOpenUserProfile={(uid) => setProfileModalUid(uid)}
        onConversationPicked={() => setMobileShowChat(true)}
        className={mobileShowChat ? 'hidden md:flex' : 'flex'}
      />

      <div className={`min-w-0 flex-1 ${mobileShowChat ? 'flex' : 'hidden md:flex'}`}>
        <ChatPanel
          devToolsOpen={devToolsOpen}
          onToggleDevTools={() => setDevToolsOpen((prev) => !prev)}
          groupDrawerOpen={groupDrawerOpen}
          onToggleGroupDrawer={handleToggleGroupDrawer}
          mediaDrawerOpen={mediaDrawerOpen}
          onToggleMediaDrawer={handleToggleMediaDrawer}
          onOpenUserProfile={(uid) => setProfileModalUid(uid)}
          onBackToList={() => setMobileShowChat(false)}
        />
      </div>

      <MediaGalleryDrawer
        open={mediaDrawerOpen && Boolean(activeConv)}
        title={activeConv?.title || activeConv?.conversationId || ''}
        messages={activeMessages}
        onClose={() => setMediaDrawerOpen(false)}
        onJumpToMessage={(msgId) => setHighlightedMsgId(msgId)}
        onOpenLightbox={setGalleryLightbox}
      />

      <GroupDrawer
        open={groupDrawerOpen && Boolean(activeGroupId)}
        groupId={activeGroupId}
        onClose={() => setGroupDrawerOpen(false)}
        onOpenUserProfile={(uid) => setProfileModalUid(uid)}
      />

      <DevToolsDrawer open={devToolsOpen} onClose={() => setDevToolsOpen(false)} />

      <SearchModal open={searchOpen} onClose={() => setSearchOpen(false)} />

      <SettingsModal
        open={settingsOpen}
        devToolsOpen={devToolsOpen}
        onToggleDevTools={() => setDevToolsOpen((prev) => !prev)}
        onClose={() => setSettingsOpen(false)}
      />

      <UserProfileModal
        userId={profileModalUid}
        groupId={activeGroupId}
        onClose={() => setProfileModalUid(null)}
      />

      <ImageLightbox image={galleryLightbox} onClose={() => setGalleryLightbox(null)} />

      <KickedModal />
    </div>
  );
}
