import { describe, expect, it } from 'vitest';
import {
  NICKNAME_MAX_CHARS,
  PASSWORD_MAX_BYTES,
  PASSWORD_MIN_BYTES,
  USERNAME_MAX_LENGTH,
  USERNAME_MIN_LENGTH,
  utf8ByteLength,
  validateLoginForm,
  validateRegisterForm,
} from './validation';

describe('auth form validation (aligned with services/identity)', () => {
  it('matches Go whitespace rules for names without trimming passwords', () => {
    expect(validateRegisterForm({ username: '\u0085abc', password: '      ', nickname: '\u0085' + 'a'.repeat(128) })).toBeNull();
    expect(validateRegisterForm({ username: '\uFEFFabc', password: '123456', nickname: '' })).toContain('3–32');
  });

  describe('validateLoginForm', () => {
    it('requires non-empty username and password', () => {
      expect(validateLoginForm({ username: '', password: 'secret' })).toBe('请输入用户名');
      expect(validateLoginForm({ username: '   ', password: 'secret' })).toBe('请输入用户名');
      expect(validateLoginForm({ username: 'alice', password: '' })).toBe('请输入密码');
    });

    it('accepts non-empty credentials without enforcing registration-only rules', () => {
      expect(validateLoginForm({ username: 'alice', password: '1234' })).toBeNull();
      expect(validateLoginForm({ username: '  alice  ', password: 'secret' })).toBeNull();
    });
  });

  describe('validateRegisterForm - username', () => {
    it('enforces 3..32 ASCII alphanumeric or underscore characters', () => {
      expect(
        validateRegisterForm({ username: '', password: 'password123', nickname: '' }),
      ).toBe('请输入用户名');

      expect(
        validateRegisterForm({
          username: 'a'.repeat(USERNAME_MIN_LENGTH - 1),
          password: 'password123',
          nickname: '',
        }),
      ).toContain('3–32');

      expect(
        validateRegisterForm({
          username: 'a'.repeat(USERNAME_MAX_LENGTH + 1),
          password: 'password123',
          nickname: '',
        }),
      ).toContain('3–32');

      for (const bad of ['alice-1', 'alice 1', 'alice.1', '测试用户']) {
        expect(
          validateRegisterForm({ username: bad, password: 'password123', nickname: '' }),
        ).toContain('字母、数字或下划线');
      }

      for (const good of ['abc', '  Alice_01  ', 'a'.repeat(USERNAME_MAX_LENGTH)]) {
        expect(
          validateRegisterForm({ username: good, password: 'password123', nickname: '' }),
        ).toBeNull();
      }
    });
  });

  describe('validateRegisterForm - password', () => {
    it('rejects passwords shorter than 6 bytes (including legacy 4-5 char inputs)', () => {
      expect(validateRegisterForm({ username: 'alice', password: '', nickname: '' })).toBe(
        '请输入密码',
      );
      expect(validateRegisterForm({ username: 'alice', password: '1234', nickname: '' })).toContain(
        String(PASSWORD_MIN_BYTES),
      );
      expect(
        validateRegisterForm({ username: 'alice', password: '12345', nickname: '' }),
      ).toContain(String(PASSWORD_MIN_BYTES));
    });

    it('accepts 6..72 UTF-8 bytes and rejects >72 bytes to match bcrypt', () => {
      expect(
        validateRegisterForm({ username: 'alice', password: '123456', nickname: '' }),
      ).toBeNull();
      expect(
        validateRegisterForm({
          username: 'alice',
          password: 'p'.repeat(PASSWORD_MAX_BYTES),
          nickname: '',
        }),
      ).toBeNull();
      expect(
        validateRegisterForm({
          username: 'alice',
          password: 'p'.repeat(PASSWORD_MAX_BYTES + 1),
          nickname: '',
        }),
      ).toContain(String(PASSWORD_MAX_BYTES));

      expect(validateRegisterForm({ username: 'alice', password: '密码', nickname: '' })).toBeNull();

      // Multi-byte UTF-8: 24 Chinese chars = 72 bytes (valid), 25 = 75 bytes (invalid)
      const validUtf8 = '密'.repeat(24);
      const invalidUtf8 = '密'.repeat(25);
      expect(utf8ByteLength(validUtf8)).toBe(72);
      expect(utf8ByteLength(invalidUtf8)).toBe(75);
      expect(
        validateRegisterForm({ username: 'alice', password: validUtf8, nickname: '' }),
      ).toBeNull();
      expect(
        validateRegisterForm({ username: 'alice', password: invalidUtf8, nickname: '' }),
      ).toContain(String(PASSWORD_MAX_BYTES));

      // Password whitespace is preserved like backend ValidatePassword
      expect(
        validateRegisterForm({ username: 'alice', password: '  1234', nickname: '' }),
      ).toBeNull();
    });
  });

  describe('validateRegisterForm - nickname', () => {
    it('enforces max 128 Unicode characters after trimming', () => {
      expect(
        validateRegisterForm({
          username: 'alice',
          password: 'password123',
          nickname: '😀'.repeat(NICKNAME_MAX_CHARS),
        }),
      ).toBeNull();

      expect(
        validateRegisterForm({
          username: 'alice',
          password: 'password123',
          nickname: '😀'.repeat(NICKNAME_MAX_CHARS + 1),
        }),
      ).toContain(String(NICKNAME_MAX_CHARS));
    });
  });
});
