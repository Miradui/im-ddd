import { useEffect, useState } from 'react';
import { ChatPanel } from '@/features/chat/ChatPanel';
import { ConversationSidebar } from '@/features/chat/ConversationSidebar';
import { KickedModal } from '@/features/chat/KickedModal';
import { DevToolsDrawer } from '@/features/devtools/DevToolsDrawer';
import { GroupDrawer } from '@/features/groups/GroupDrawer';
import { SearchModal } from '@/features/search/SearchModal';
import { useConversationStore } from '@/stores/conversationStore';

interface ChatWorkspaceProps {
  darkMode: boolean;
  onToggleDarkMode: () => void;
}

export function ChatWorkspace({ darkMode, onToggleDarkMode }: ChatWorkspaceProps) {
  const [devToolsOpen, setDevToolsOpen] = useState(true);
  const [groupDrawerOpen, setGroupDrawerOpen] = useState(false);
  const [searchOpen, setSearchOpen] = useState(false);

  const activeConv = useConversationStore((s) =>
    s.activeConversationId ? s.conversations[s.activeConversationId] : undefined,
  );
  const activeGroupId = activeConv?.convType === 'group' ? activeConv.peerId : null;

  useEffect(() => {
    if (!activeGroupId) {
      setGroupDrawerOpen(false);
    }
  }, [activeGroupId]);

  useEffect(() => {
    const handleGlobalKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault();
        setSearchOpen((prev) => !prev);
      }
    };
    window.addEventListener('keydown', handleGlobalKeyDown);
    return () => window.removeEventListener('keydown', handleGlobalKeyDown);
  }, []);

  return (
    <div className="flex h-screen w-screen overflow-hidden bg-slate-50 text-slate-900 dark:bg-slate-950 dark:text-slate-100">
      <ConversationSidebar
        darkMode={darkMode}
        onToggleDarkMode={onToggleDarkMode}
        onOpenSearch={() => setSearchOpen(true)}
      />
      <ChatPanel
        devToolsOpen={devToolsOpen}
        onToggleDevTools={() => setDevToolsOpen((prev) => !prev)}
        groupDrawerOpen={groupDrawerOpen}
        onToggleGroupDrawer={() => setGroupDrawerOpen((prev) => !prev)}
      />
      <GroupDrawer
        open={groupDrawerOpen && Boolean(activeGroupId)}
        groupId={activeGroupId}
        onClose={() => setGroupDrawerOpen(false)}
      />
      <DevToolsDrawer open={devToolsOpen} onClose={() => setDevToolsOpen(false)} />
      <SearchModal open={searchOpen} onClose={() => setSearchOpen(false)} />
      <KickedModal />
    </div>
  );
}
