import { useEffect, useState } from 'react';
import { bootstrapSession } from '@/core/runtime';
import { AuthPage } from '@/features/auth/AuthPage';
import { ChatWorkspace } from '@/features/chat/ChatWorkspace';
import { useAuthStore } from '@/stores/authStore';
import { useExperienceStore } from '@/stores/experienceStore';

export function App() {
  const isAuthenticated = useAuthStore((s) => s.isAuthenticated);
  const theme = useExperienceStore((s) => s.theme);
  const setTheme = useExperienceStore((s) => s.setTheme);

  const [systemPrefersDark, setSystemPrefersDark] = useState<boolean>(() => {
    if (typeof window === 'undefined') return true;
    return window.matchMedia?.('(prefers-color-scheme: dark)').matches ?? true;
  });

  useEffect(() => {
    if (typeof window === 'undefined' || !window.matchMedia) return;
    const mq = window.matchMedia('(prefers-color-scheme: dark)');
    const handler = (e: MediaQueryListEvent) => setSystemPrefersDark(e.matches);
    mq.addEventListener('change', handler);
    return () => mq.removeEventListener('change', handler);
  }, []);

  const darkMode = theme === 'dark' || (theme === 'system' && systemPrefersDark);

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

  const toggleDarkMode = () => setTheme(darkMode ? 'light' : 'dark');

  if (!isAuthenticated) {
    return <AuthPage darkMode={darkMode} onToggleDarkMode={toggleDarkMode} />;
  }

  return <ChatWorkspace darkMode={darkMode} onToggleDarkMode={toggleDarkMode} />;
}

export default App;
