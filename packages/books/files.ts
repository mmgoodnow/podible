export function supportsAudio(ext: string): boolean {
  return ext === ".mp3" || ext === ".m4b" || ext === ".m4a" || ext === ".mp4";
}

export function supportsEbook(ext: string): boolean {
  return ext === ".epub" || ext === ".pdf";
}

// A bundle can be inspected for both items. Publication still requires a
// successful independent import for each, not just a plausible filename.
export function isBookBundle(extensions: readonly string[]) {
  return extensions.some(supportsAudio) && extensions.some(supportsEbook);
}
