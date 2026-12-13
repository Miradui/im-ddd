import { trimAuthField } from '@/core/api/auth-input';
/**
 * Auth form validation rules aligned with backend identity domain invariants:
 * - services/identity/internal/domain/model/user_account.go
 *   - ValidateUsername: 3..32 bytes of [A-Za-z0-9_]
 *   - ValidatePassword: 6..72 UTF-8 bytes (bcrypt upper bound, not trimmed)
 *   - Profile.Validate: nickname <= 128 Unicode code points (trimmed)
 * - services/identity/internal/usecase/command/auth_handler.go
 *   - Login: non-empty trimmed username & non-empty password
 */

export const USERNAME_MIN_LENGTH = 3;
export const USERNAME_MAX_LENGTH = 32;
export const USERNAME_PATTERN = /^[A-Za-z0-9_]{3,32}$/;

export const PASSWORD_MIN_BYTES = 6;
export const PASSWORD_MAX_BYTES = 72;

export const NICKNAME_MAX_CHARS = 128;

const utf8Encoder = new TextEncoder();

export function utf8ByteLength(value: string): number {
  return utf8Encoder.encode(value).length;
}

export function unicodeCharLength(value: string): number {
  return Array.from(value).length;
}

export interface LoginFormInput {
  username: string;
  password: string;
}

export interface RegisterFormInput {
  username: string;
  password: string;
  nickname: string;
}

export function validateLoginForm(input: LoginFormInput): string | null {
  if (!trimAuthField(input.username)) {
    return '请输入用户名';
  }
  if (!input.password) {
    return '请输入密码';
  }
  return null;
}

export function validateRegisterForm(input: RegisterFormInput): string | null {
  const trimmedUser = trimAuthField(input.username);
  if (!trimmedUser) {
    return '请输入用户名';
  }
  if (!USERNAME_PATTERN.test(trimmedUser)) {
    return `用户名须为 ${USERNAME_MIN_LENGTH}–${USERNAME_MAX_LENGTH} 位字母、数字或下划线`;
  }

  const trimmedNickname = trimAuthField(input.nickname);
  if (trimmedNickname && unicodeCharLength(trimmedNickname) > NICKNAME_MAX_CHARS) {
    return `显示昵称不能超过 ${NICKNAME_MAX_CHARS} 个字符`;
  }

  if (!input.password) {
    return '请输入密码';
  }
  const passwordBytes = utf8ByteLength(input.password);
  if (passwordBytes < PASSWORD_MIN_BYTES) {
    return `密码长度须为 ${PASSWORD_MIN_BYTES}–${PASSWORD_MAX_BYTES} 字节`;
  }
  if (passwordBytes > PASSWORD_MAX_BYTES) {
    return `密码不能超过 ${PASSWORD_MAX_BYTES} 字节（兼容 bcrypt 限制）`;
  }

  return null;
}
