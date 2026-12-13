// Match Go strings.TrimSpace, including U+0085 and excluding U+FEFF.
export function trimAuthField(value: string): string {
  return value.replace(/^\p{White_Space}+|\p{White_Space}+$/gu, '');
}
