import { useEffect, useState } from 'react';
import { bootstrapSession } from '@/core/runtime';
import { AuthPage } from '@/features/auth/AuthPage';
import { ChatWorkspace } from '@/features/chat/ChatWorkspace';
import { useAuthStore } from '@/stores/authStore';

export function App() {
  const isAuthenticated = useAuthStore((s) => s.isAuthenticated);
  const [darkMode, setDarkMode] = useState<boolean>(() => {
    if (typeof window === 'undefined') return true;
    return window.matchMedia?.('(prefers-color-scheme: dark)').matches ?? true;
  });

  useEffect(() => {
    const root = document.documentElement;
    if (darkMode) {
      root.classList.add('dark');
    } else {
      root.classList.remove('dark');
    }
  }, [darkMode]);

  useEffect(() => {
    if (isAuthenticated) {
      void bootstrapSession();
    }
  }, [isAuthenticated]);

  const toggleDarkMode = () => setDarkMode((prev) => !prev);

  if (!isAuthenticated) {
    return <AuthPage darkMode={darkMode} onToggleDarkMode={toggleDarkMode} />;
  }

  return <ChatWorkspace darkMode={darkMode} onToggleDarkMode={toggleDarkMode} />;
}

export default App;
