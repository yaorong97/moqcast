export function updateText(selector: string, value: string) {
  const element = document.querySelector<HTMLElement>(selector);
  if (element && element.textContent !== value) {
    element.textContent = value;
  }
}

export function updateHtml(selector: string, value: string) {
  const element = document.querySelector<HTMLElement>(selector);
  if (element && element.innerHTML !== value) {
    element.innerHTML = value;
  }
}

export function setButtonDisabled(selector: string, disabled: boolean) {
  const button = document.querySelector<HTMLButtonElement>(selector);
  if (button) {
    button.disabled = disabled;
  }
}
