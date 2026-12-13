export const videoExtensions = [".mkv", ".mp4", ".m4v", ".avi", ".mov", ".ts"] as const;
const extensions: ReadonlySet<string> = new Set(videoExtensions);

// Canonical objects have lowercase extensions. Source names can be mixed case.
export const isVideoExtension = (extension: string) => extensions.has(extension);
export const playableVideoMember = (name: string) => {
  const dot = name.lastIndexOf(".");
  return dot >= 0 && isVideoExtension(name.slice(dot).toLowerCase());
};
