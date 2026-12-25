const copyButton = document.querySelector('#copy-repo');
const repoUrl = document.querySelector('#repo-url');
const copyStatus = document.querySelector('#copy-status');
const translateText = (key, fallback) => window.MetroBitchI18n?.t(key) || fallback;

if (window.matchMedia?.('(prefers-reduced-motion: reduce)').matches) {
  document.querySelectorAll('.signal-circuits animateMotion').forEach((motion) => motion.remove());
}

copyButton?.addEventListener('click', async () => {
  const value = repoUrl?.textContent?.trim();
  if (!value || !copyStatus) return;

  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(value);
    } else {
      const helper = document.createElement('textarea');
      helper.value = value;
      helper.setAttribute('readonly', '');
      helper.style.position = 'fixed';
      helper.style.opacity = '0';
      document.body.append(helper);
      helper.select();
      const copied = document.execCommand('copy');
      helper.remove();
      if (!copied) throw new Error('Clipboard unavailable');
    }
    copyStatus.textContent = translateText('copy.success', 'URL copied. Paste it into Render.');
    copyButton.textContent = `${translateText('render.copied', 'Copied')} ✓`;
  } catch {
    copyStatus.textContent = translateText('copy.fail', 'Could not copy; press and hold the URL to copy it.');
  }
});

window.addEventListener('metro-bitch:languagechange', () => {
  if (copyStatus) copyStatus.textContent = '';
});

const quickMenu = document.querySelector('#quick-menu');
const quickMenuTrigger = document.querySelector('#quick-menu-trigger');
const quickMenuClose = document.querySelector('.quick-menu-close');
let quickMenuReturnFocus = null;

function openQuickMenu() {
  if (!quickMenu || quickMenu.open) return;
  quickMenuReturnFocus = document.activeElement;
  quickMenu.showModal();
  quickMenuTrigger?.setAttribute('aria-expanded', 'true');
}

function closeQuickMenu(destination) {
  if (!quickMenu?.open) return;
  const finish = () => {
    if (quickMenu.open) quickMenu.close();
    quickMenuTrigger?.setAttribute('aria-expanded', 'false');
    if (destination) window.location.hash = destination;
    else if (quickMenuReturnFocus instanceof HTMLElement) quickMenuReturnFocus.focus();
  };

  if (window.matchMedia('(prefers-reduced-motion: reduce)').matches) {
    finish();
    return;
  }

  const animation = quickMenu.animate(
    [{ opacity: 1, transform: 'translateY(0) scaleY(1)' }, { opacity: 0, transform: 'translateY(-5px) scaleY(.96)' }],
    { duration: 150, easing: 'cubic-bezier(.4, 0, 1, 1)', fill: 'forwards' },
  );
  animation.addEventListener('finish', () => {
    animation.cancel();
    finish();
  }, { once: true });
}

quickMenuTrigger?.addEventListener('click', openQuickMenu);
quickMenuClose?.addEventListener('click', () => closeQuickMenu());
quickMenu?.addEventListener('click', (event) => {
  if (event.target === quickMenu) closeQuickMenu();
  const link = event.target instanceof Element ? event.target.closest('a[href^="#"]') : null;
  if (link) {
    event.preventDefault();
    closeQuickMenu(link.getAttribute('href'));
  }
});
quickMenu?.addEventListener('close', () => quickMenuTrigger?.setAttribute('aria-expanded', 'false'));

const releaseGuide = document.querySelector('#release-guide');
const releaseClose = document.querySelector('#release-close');
const releaseCancel = document.querySelector('#release-cancel');
const releaseDestination = document.querySelector('#release-destination');
const releaseAppName = document.querySelector('#release-app-name');
let activeReleaseTrigger = null;

document.querySelectorAll('.release-trigger').forEach((trigger) => {
  trigger.addEventListener('click', () => {
    if (!releaseGuide || !releaseDestination || !releaseAppName) return;
    activeReleaseTrigger = trigger;
    releaseDestination.href = trigger.dataset.releaseUrl;
    releaseAppName.textContent = trigger.dataset.releaseApp;
    trigger.setAttribute('aria-expanded', 'true');
    releaseGuide.showModal();
    releaseCancel?.focus();
  });
});

const closeReleaseGuide = () => {
  if (releaseGuide?.open) releaseGuide.close();
};
releaseClose?.addEventListener('click', closeReleaseGuide);
releaseCancel?.addEventListener('click', closeReleaseGuide);
releaseDestination?.addEventListener('click', closeReleaseGuide);
releaseGuide?.addEventListener('click', (event) => {
  if (event.target === releaseGuide) closeReleaseGuide();
});
releaseGuide?.addEventListener('close', () => {
  activeReleaseTrigger?.setAttribute('aria-expanded', 'false');
  activeReleaseTrigger?.focus();
  activeReleaseTrigger = null;
});
