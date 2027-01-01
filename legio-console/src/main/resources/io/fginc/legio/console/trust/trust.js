'use strict';
const $ = selector => document.querySelector(selector);
const theme = $('select');
theme.value = localStorage.getItem('theme') === 'forest' ? 'forest' : 'slate';
document.documentElement.dataset.theme = theme.value;
theme.onchange = () => {
  document.documentElement.dataset.theme = theme.value;
  localStorage.setItem('theme', theme.value);
};
if (location.hash) {
  sessionStorage.setItem('key', location.hash.slice(1));
  history.replaceState(null, '', '/');
}
const headers = {Authorization: 'Bearer ' + sessionStorage.getItem('key')};
const states = {
  INVITED: 'Invitation créée', PENDING: 'À vérifier', APPROVED: 'Approuvé',
  QUARANTINED: 'En quarantaine', REVOKED: 'Révoqué', EXPIRED: 'Expiré'
};
const actions = {
  approve: ['Approuver', 'Comparez cette empreinte SHA-256 avec celle affichée sur le poste candidat via un canal indépendant. Confirmez uniquement si elles correspondent.'],
  quarantine: ['Isoler', 'Les liaisons avec les autres membres seront interrompues. Vous pourrez rétablir cet accès.'],
  resume: ['Rétablir', 'Ce membre pourra de nouveau communiquer avec le cluster.'],
  revoke: ['Révoquer', 'Cette décision est définitive. Une nouvelle invitation et un autre identifiant seront nécessaires.']
};
const dialog = $('dialog');
let previous;
let reading, deciding = false;
function decide(action, id, hash) {
  if (deciding) {
    window.alert("Une décision est en cours. Attendez son résultat avant de réessayer.");
    return;
  }
  dialog.querySelector('h2').textContent = actions[action][0] + ' · ' + id;
  dialog.querySelector('p').textContent = actions[action][1];
  dialog.querySelector('code').textContent = action === 'approve' ? hash : '';
  dialog.returnValue = '';
  dialog.onclose = async () => {
    if (dialog.returnValue !== 'confirm') return;
    deciding = true;
    reading?.abort();
    try {
      const response = await fetch('/admin/' + action, {method: 'POST', headers, signal: AbortSignal.timeout(10000), body: id + '\t' + hash});
      if (!response.ok) throw Error();
    } catch {
      window.alert("Décision non confirmée. Vérifiez l’état du membre avant de réessayer.");
    } finally {
      deciding = false;
      refresh();
    }
  };
  dialog.showModal();
}
function card([id, host, state, expiry, contact, hash]) {
  const article = $('template').content.firstElementChild.cloneNode(true);
  article.querySelector('h2').textContent = id;
  const badge = article.querySelector('span');
  badge.textContent = states[state];
  badge.className = state;
  const fields = article.querySelectorAll('dd');
  fields[0].textContent = host;
  fields[1].textContent = new Date(expiry).toLocaleString('fr-FR');
  fields[2].textContent = contact === '-' ? 'Aucun' : new Date(contact).toLocaleString('fr-FR');
  article.querySelector('.print').hidden = hash === '-';
  article.querySelector('small').textContent = (state === 'PENDING' ? 'Demande' : 'Empreinte') + ' · SHA-256';
  article.querySelector('code').textContent = hash;
  const controls = {PENDING: 'approve', APPROVED: 'quarantine', QUARANTINED: 'resume'};
  for (const action of [controls[state], state !== 'REVOKED' && 'revoke'].filter(Boolean)) {
    const button = document.createElement('button');
    button.className = action;
    button.textContent = actions[action][0];
    button.onclick = () => decide(action, id, hash);
    article.querySelector('footer').append(button);
  }
  return article;
}
let timer;
async function refresh() {
  clearTimeout(timer);
  if (!deciding && !dialog.open) {
    const controller = reading = new AbortController();
    const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(10000)]);
    const alert = $('[role=alert]');
    try {
      const response = await fetch('/admin/nodes', {headers, signal});
      if (!response.ok) throw Error();
      const text = await response.text();
      if (controller.signal.aborted) return;
      alert.hidden = true;
      if (text !== previous) {
        const rows = text.split('\n').map(line => line.split('\t'));
        const pending = rows.filter(row => row[2] === 'PENDING');
        $('#summary').textContent = rows.length + (rows.length === 1 ? ' identité · ' : ' identités · ') + pending.length + ' en attente';
        $('section').replaceChildren(...pending.concat(rows.filter(row => row[2] !== 'PENDING')).map(card));
        previous = text;
      }
    } catch {
      if (controller.signal.aborted) return;
      alert.textContent = 'Accès interrompu. Ouvrez le lien privé affiché par la console.';
      alert.hidden = false;
      $('section').replaceChildren();
      previous = undefined;
    } finally {
      if (reading === controller) reading = null;
    }
  }
  timer = setTimeout(refresh, 2000);
}
refresh();
