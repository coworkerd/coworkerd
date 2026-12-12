// Image content can be shared with another build even when this fixture's tag
// is unique. Never force-remove another user's container or shared image.
export async function removeFixtureImage(command, image, project, warn = console.warn) {
  try {
    await command('docker', ['image', 'rm', image], { cleanup: true });
    return true;
  } catch (error) {
    if (!/image is in use by a container|image is being used by (?:running|stopped) container/.test(error.message)) {
      throw error;
    }
    const owned = await command('docker', ['ps', '-a', '-q',
      '--filter', `label=com.docker.compose.project=${project}`], { cleanup: true });
    // A surviving fixture container is a teardown failure, not shared content.
    if (owned.trim()) throw error;
    warn(`Retained image artifact ${image}: still in use after all fixture containers were removed`);
    return false;
  }
}
