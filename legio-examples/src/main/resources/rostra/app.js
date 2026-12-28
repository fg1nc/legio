'use strict';

const $ = id => document.getElementById(id);
const draft = $('draft');
const feed = $('feed');
const dialog = $('dialog');
const panel = $('panel');
const roomIcons = new Map([['general', 'chat'], ['dev', 'code'], ['detente', 'coffee']]);
const drafts = new Map();
const contacts = new Map();
let room = 'general';
let snapshot;
let revision = 0;
let toastTimer;
let sending = false;
let lastTyping = 0;
const rendered = new WeakMap();

function el(tag, cls, text) {
  const item = document.createElement(tag);
  if (cls) item.className = cls;
  if (text != null) item.textContent = text;
  return item;
}

function icon(name) {
  const ns = 'http://www.w3.org/2000/svg';
  const svg = document.createElementNS(ns, 'svg');
  const use = document.createElementNS(ns, 'use');
  use.setAttribute('href', '#' + name);
  svg.append(use);
  return svg;
}

function avatar(user, online = false) {
  const item = el('span', online ? 'avatar live' : 'avatar');
  item.dataset.avatar = user.avatar;
  return item;
}

function button(label, action, cls, child) {
  const item = el('button', cls);
  item.type = 'button';
  item.title = label;
  item.setAttribute('aria-label', label);
  item.append(child ?? label);
  item.onclick = () => execute(() => action(item));
  return item;
}

function notice(message) {
  clearTimeout(toastTimer);
  $('notice').textContent = message;
  $('notice').hidden = !message;
  toastTimer = setTimeout(() => $('notice').hidden = true, 3800);
}

async function execute(task) {
  try {
    await task();
  } catch (error) {
    if (dialog.open) {
      panel.querySelector('.error')?.remove();
      panel.append(el('p', 'error', error.message));
    } else notice(error.message);
  }
}

async function api(action, body = {}) {
  const response = await fetch('/api/' + action, {
    method: 'POST',
    headers: {'Content-Type': 'application/json', 'X-Rostra': '1', 'X-Session': sessionStorage.token || ''},
    body: JSON.stringify(body)
  });
  if (response.status === 401) {
    sessionStorage.removeItem('token');
    location.reload();
  }
  if (!response.ok) throw new Error((await response.json()).error);
  return action === 'download' ? response.blob() : response.json();
}

// Ignore late replies from a previous conversation or an older refresh.
async function refresh() {
  const request = ++revision;
  const data = await api('state', {room});
  if (request !== revision) return;
  snapshot = data;
  renderDirectory();
  renderNetwork();
  renderMessages();
}

async function heartbeat() {
  try {
    if (!sessionStorage.token) sessionStorage.token = (await api('join')).token;
    await refresh();
  } catch (error) {
    $('status').textContent = 'Reconnexion…';
    $('status').classList.add('pending');
    if (!snapshot) notice(error.message);
  } finally {
    setTimeout(heartbeat, document.hidden ? 10000 : 1500);
  }
}

document.addEventListener('visibilitychange', () => {
  if (!document.hidden && snapshot) execute(refresh);
});

async function update(action, body) {
  await api(action, body);
  await refresh();
}

// Preserve focus and scrolling between heartbeats when the contents did not change.
function changed(container, values) {
  const key = JSON.stringify(values);
  if (rendered.get(container) === key) return false;
  rendered.set(container, key);
  return true;
}

function drawer(side) {
  $('shade').hidden = !side;
  for (const id of ['left', 'right']) $(id).classList.toggle('open', side === id);
}

$('openLeft').onclick = () => drawer('left');
$('openRight').onclick = () => drawer('right');
$('shade').onclick = () => drawer();
document.addEventListener('keydown', e => {
  if (e.key === 'Escape' && !dialog.open) drawer();
});
matchMedia('(max-width: 960px)').onchange = () => drawer();

async function select(id) {
  drawer();
  if (room === id || sending) return;
  drafts.set(room, draft.value);
  lastTyping = 0;
  room = id;
  draft.value = drafts.get(id) || '';
  resizeDraft();
  clearFile();
  search(false);
  $('thread').replaceChildren();
  rendered.delete($('thread'));
  $('typing').textContent = '';
  $('composer').inert = true;
  await refresh();
}

function renderDirectory() {
  const {state, user, unread, hosts} = snapshot;
  const {online, rooms} = state;
  $('composer').inert = false;
  if (!changed($('left'), [room, rooms, online, user, unread, hosts])) return;
  const live = new Set(online.map(u => u.id));
  for (const person of [...Object.values(unread), ...online]) {
    if (person.id !== user.id) contacts.set('dm:' + person.id, person);
  }
  const recipient = contacts.get(room);
  const title = recipient?.name ?? rooms.find(r => r.id === room)?.name;
  $('roomTitle').textContent = title;
  $('roomTitle').title = title;
  $('kind').textContent = recipient ? 'Message privé' : 'Salon public';
  $('channels').replaceChildren(...rooms.map(({id, name}) => {
    const row = button(name, () => select(id), room === id ? 'active' : '', icon(roomIcons.get(id) || 'hash'));
    row.append(el('span', 'label', name));
    return row;
  }));
  function personRow(person) {
    const id = 'dm:' + person.id;
    const self = person.id === user.id;
    const row = button(person.name, self ? editProfile : () => select(id), room === id ? 'active' : '',
      avatar(person, live.has(person.id)));
    row.append(el('span', 'label', person.name));
    if (unread[id]) row.append(el('span', 'badge'));
    if (hosts.includes(person.id)) row.title += ' · Profil de démonstration';
    return row;
  }
  const order = person => hosts.includes(person.id) ? hosts.indexOf(person.id) : hosts.length;
  const people = [...online].sort((a, b) => order(a) - order(b));
  $('online').replaceChildren(...people.map(person => {
    const row = personRow(person);
    if (hosts.includes(person.id)) row.append(el('small', '', 'Démo'));
    return row;
  }));
  $('contacts').replaceChildren(...[...contacts.values()].sort((a, b) => order(a) - order(b)).map(personRow));
  $('profile').replaceChildren(avatar(user, true), el('span', 'label', user.name), icon('settings'));
  const offline = recipient && !live.has(recipient.id);
  for (const control of $('composer').elements) control.disabled = !!offline;
  draft.placeholder = offline ? 'Profil hors ligne' : (recipient ? 'Écrire à ' : 'Écrire dans ') + title + '…';
}

function address(member) {
  const host = member.host.includes(':') ? '[' + member.host + ']' : member.host;
  return host + ':' + member.port;
}

function renderNetwork() {
  const {nodes, node, redundancy} = snapshot;
  const count = nodes.filter(n => n.online).length;
  $('status').classList.toggle('pending', redundancy !== 'SAFE');
  $('status').textContent = count + (count === 1 ? ' nœud en ligne' : ' nœuds en ligne');
  const graph = $('graph');
  if (!changed(graph, [nodes, node, redundancy])) return;
  if (dialog.open && dialog.dataset.mode === 'network') networkPanel();
  if (snapshot.lan) {
    $('manage').textContent = 'Détails du réseau';
    graph.classList.add('lan');
    graph.replaceChildren();
    for (const member of nodes) {
      const row = el('div', member.id === node ? 'local' : '');
      row.append(el('span', 'label', address(member)));
      if (member.id === node) row.append(el('small', '', 'Ici'));
      graph.append(row);
    }
    if (count === 1) graph.append(el('small', '', 'En attente des autres postes…'));
    return;
  }
  const positions = {A: [50, 16], B: [80, 83], C: [20, 83]};
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  graph.replaceChildren(svg);
  nodes.forEach((member, index) => {
    const next = nodes[(index + 1) % nodes.length];
    const [x, y] = positions[member.id];
    const [endX, endY] = positions[next.id];
    const line = document.createElementNS(svg.namespaceURI, 'line');
    for (const [k,v] of Object.entries({x1:x, y1:y, x2:endX, y2:endY})) line.setAttribute(k, v + '%');
    if (!member.online || !next.online) line.setAttribute('stroke-dasharray', '3 6');
    svg.append(line);
    const item = button('Utiliser le nœud ' + member.id, () => update('route', {node: member.id}), '', member.id);
    item.disabled = !member.online;
    item.setAttribute('aria-pressed', node === member.id);
    item.style.left = x + '%';
    item.style.top = y + '%';
    graph.append(item);
  });
}

function ballot(message) {
  const box = el('div', 'ballot');
  box.append(el('h3', '', message.text));
  const votes = Object.values(message.votes);
  message.options.forEach((text, option) => {
    const percent = Math.round(100 * votes.filter(v => v === option).length / (votes.length || 1));
    const selected = message.votes[snapshot.user.id] === option;
    const radio = el('span', 'radio');
    if (selected) radio.append(icon('tick'));
    const choice = button(text + ' · ' + percent + ' %', () => update('vote', {room, id: message.id, option}), 'choice', radio);
    choice.setAttribute('aria-pressed', selected);
    const track = el('span', 'track');
    const fill = el('span', 'fill');
    fill.style.width = percent + '%';
    track.append(fill);
    choice.append(el('span', '', text), track, el('small', '', percent + ' %'));
    box.append(choice);
  });
  box.append(el('small', '', votes.length + (votes.length === 1 ? ' vote' : ' votes')));
  return box;
}

async function download(message) {
  const blob = await api('download', {room, id: message.attachment});
  const link = el('a');
  link.href = URL.createObjectURL(blob);
  link.download = message.filename;
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 5000);
}

function messageRow(message, date) {
  const {author, id, reactions} = message;
  const row = el('article');
  const content = el('div', 'content');
  const meta = el('div', 'meta');
  const time = date.toLocaleTimeString('fr-FR', {hour:'2-digit', minute:'2-digit'});
  meta.append(el('strong', '', author.name), el('time', '', time));
  content.append(meta);
  if (message.options.length) content.append(ballot(message));
  else if (message.text) content.append(el('p', '', message.text));
  if (message.attachment) {
    const file = button(message.filename, () => download(message), 'download', icon('clip'));
    file.append(el('span', 'label', message.filename));
    content.append(file);
  }
  const react = emoji => update('react', {room, id, emoji});
  const chips = el('div', 'chips');
  for (const [emoji, ids] of Object.entries(reactions)) {
    const chip = button(emoji + ' ' + ids.length, () => react(emoji));
    chip.setAttribute('aria-pressed', ids.includes(snapshot.user.id));
    chips.append(chip);
  }
  if (chips.childElementCount) content.append(chips);
  row.append(avatar(author), content, button('Réagir', item => emojis(item, react), 'react', icon('smile')));
  return row;
}

function renderMessages() {
  const {messages, typing} = snapshot.state;
  const query = $('query').value.toLocaleLowerCase().trim();
  const thread = $('thread');
  $('typing').textContent = typing.length ? '•••  ' + typing.map(p => p.name).join(', ') +
    (typing.length > 1 ? ' écrivent…' : ' écrit…') : '';
  if (!changed(thread, [room, query, messages])) return;
  const follow = feed.scrollHeight - feed.scrollTop - feed.clientHeight < 60;
  const rows = [];
  let previous;
  for (const message of messages) {
    const searchable = [message.author.name, message.text, message.filename, ...message.options].join(' ');
    if (query && !searchable.toLocaleLowerCase().includes(query)) continue;
    const date = new Date(message.time);
    const day = date.toDateString();
    if (previous !== day) rows.push(el('div', 'day', day === new Date().toDateString() ? 'Aujourd’hui'
      : date.toLocaleDateString('fr-FR', {dateStyle:'long'})));
    previous = day;
    rows.push(messageRow(message, date));
  }
  if (!rows.length) {
    rows.push(el('p', 'empty', query ? 'Aucun résultat.' : 'Lance la discussion avec un premier message.'));
    if (!query && snapshot.lan && room === 'general') {
      rows.push(button('Choisir mon nom et mon portrait', editProfile, 'link personalize'));
    }
  }
  thread.replaceChildren(...rows);
  if (follow && !query) feed.scrollTop = feed.scrollHeight;
}

function openDialog(title, mode = '') {
  $('dialogTitle').textContent = title;
  dialog.dataset.mode = mode;
  panel.replaceChildren();
  dialog.showModal();
}

$('closeDialog').onclick = () => dialog.close();

function form(title, submit, action) {
  openDialog(title);
  const fields = el('form');
  const save = el('button', 'primary', submit);
  save.type = 'submit';
  fields.append(save);
  panel.append(fields);
  fields.onsubmit = e => {
    e.preventDefault();
    save.disabled = true;
    execute(async () => {
      try {
        await action();
        dialog.close();
      } finally {
        save.disabled = false;
      }
    });
  };
  return (...items) => save.before(...items);
}

function field(label, limit, value = '') {
  const box = el('label', '', label);
  const input = el('input');
  input.value = value;
  input.required = true;
  input.maxLength = limit;
  box.append(input);
  return {box, input};
}

function editProfile() {
  let selected = snapshot.user.avatar;
  const name = field('Prénom ou pseudo', 32, snapshot.user.name);
  const add = form('Mon profil', 'Enregistrer', () => update('profile', {name:name.input.value, avatar:selected}));
  const faces = el('div', 'faces');
  for (let i = 1; i <= 8; i++) {
    const face = button('Portrait ' + i, item => {
      selected = String(i);
      for (const other of faces.children) other.setAttribute('aria-pressed', other === item);
    }, '', avatar({avatar:i}));
    face.setAttribute('aria-pressed', selected === String(i));
    faces.append(face);
  }
  add(name.box, faces);
  name.input.focus();
}

$('profile').onclick = editProfile;
$('addRoom').onclick = () => {
  const name = field('Nom du salon', 32);
  name.input.pattern = '[a-z0-9][a-z0-9\\-]{0,31}';
  const add = form('Nouveau salon', 'Créer le salon', async () => {
    const id = name.input.value;
    await api('room', {room:id});
    await select(id);
  });
  add(name.box, el('small', '', 'Minuscules sans accent, chiffres et tirets. Exemple : cafe-roma'));
  name.input.focus();
};

$('poll').onclick = () => {
  const question = field('Question', 240);
  const options = [];
  const add = form('Nouveau sondage', 'Publier', async () => {
    await update('poll', {room, text:question.input.value, options:options.map(item => item.value).filter(Boolean)});
    feed.scrollTop = feed.scrollHeight;
  });
  const more = button('+ Ajouter un choix', addOption, 'link');
  add(question.box, more);
  function addOption() {
    const answer = field('Choix ' + (options.length + 1), 80);
    answer.input.required = options.length < 2;
    options.push(answer.input);
    more.before(answer.box);
    more.hidden = options.length === 6;
  }
  addOption();
  addOption();
  question.input.focus();
};

function networkPanel() {
  const {nodes, node, redundancy} = snapshot;
  if (snapshot.lan) {
    panel.replaceChildren(el('p', '', 'Rostra · Réseau local'));
    for (const member of nodes) {
      const row = el('div', 'power');
      row.append(el('span', '', address(member)), el('small', '', member.id === node ? 'Ce poste' : 'Distant'));
      panel.append(row);
    }
    panel.append(el('small', '', nodes.length === 1
      ? 'Sur les autres postes, lance Rostra avec --lan et le même secret. Si le multicast est bloqué, utilise LEGIO_SEEDS avec l’adresse ci-dessus.'
      : redundancy === 'SAFE' ? 'Réplication à jour · une copie de secours.' : 'Réplication en cours…'));
    return;
  }
  const ready = nodes.every(n => n.online);
  panel.replaceChildren(el('p', '', 'Cet onglet utilise le nœud ' + node + '.'),
    el('small', '', redundancy === 'SAFE' ? 'Réplication à jour · une copie de secours.' : 'Réplication en cours…'));
  for (const member of nodes) {
    const row = el('div', 'power');
    const toggle = button(member.online ? 'Arrêter' : 'Démarrer', async () => {
      const buttons = panel.querySelectorAll('button');
      buttons.forEach(b => b.disabled = true);
      toggle.textContent = 'En cours…';
      try {
        await update('power', {node:member.id, online:!member.online});
      } finally {
        if (dialog.open && dialog.dataset.mode === 'network') networkPanel();
      }
    }, 'link');
    toggle.disabled = member.online && !ready;
    row.append(el('span', '', member.id + ' · ' + (member.online ? '127.0.0.1:' + member.port : 'hors ligne')), toggle);
    panel.append(row);
  }
  panel.append(el('small', '', 'Garde deux nœuds en ligne. Si tu arrêtes le tien, cet onglet passe automatiquement sur un autre.'));
}

$('manage').onclick = () => {
  openDialog('Cluster Legio', 'network');
  networkPanel();
};

$('preferences').onclick = () => {
  openDialog('Préférences');
  const compact = el('input');
  compact.type = 'checkbox';
  compact.checked = document.body.classList.contains('compact');
  compact.onchange = () => {
    sessionStorage.compact = String(compact.checked);
    document.body.classList.toggle('compact', compact.checked);
  };
  const setting = el('label', 'setting', 'Messages compacts');
  setting.append(compact);
  const link = el('a', 'link', 'Ouvrir un autre profil ↗');
  link.href = '/';
  link.target = '_blank';
  link.rel = 'noopener';
  panel.append(setting, button('Modifier mon profil', editProfile, 'link'), link,
    el('small', '', 'Les 100 derniers messages de chaque conversation restent en mémoire jusqu’à l’arrêt de la démo.'));
};

function search(open) {
  $('query').hidden = !open;
  $('query').value = '';
  if (open) $('query').focus();
}

$('toggleSearch').onclick = () => {
  search($('query').hidden);
  renderMessages();
};
$('query').oninput = renderMessages;

function emojis(anchor, action) {
  const palette = $('palette');
  const symbols = ['👍', '❤️', '😂', '🔥', '🎉', '👀'];
  palette.replaceChildren(...symbols.map(symbol => button(symbol, () => {
    palette.hidePopover();
    return action(symbol);
  })));
  palette.showPopover();
  const bounds = anchor.getBoundingClientRect();
  palette.style.left = Math.max(4, Math.min(innerWidth - palette.offsetWidth - 8, bounds.right - palette.offsetWidth)) + 'px';
  palette.style.top = Math.max(4, bounds.top - palette.offsetHeight - 8) + 'px';
}

$('emoji').onclick = () => emojis($('emoji'), symbol => {
  draft.setRangeText(symbol, draft.selectionStart, draft.selectionEnd, 'end');
  draft.focus();
  resizeDraft();
});

function clearFile() {
  $('file').value = '';
  $('selectedFile').hidden = true;
}

$('attach').onclick = () => $('file').click();
$('file').onchange = () => {
  const file = $('file').files[0];
  if (!file || !file.size || file.size > 2 * 1024 * 1024) {
    clearFile();
    if (file) notice('Fichier vide ou supérieur à 2 Mio.');
    return;
  }
  $('selectedFile').hidden = false;
  $('selectedFile').replaceChildren(el('span', 'label', file.name), button('Retirer', clearFile, '', icon('cross')));
};

function encode(file) {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(reader.result.split(',')[1]);
    reader.onerror = () => reject(reader.error);
    reader.readAsDataURL(file);
  });
}

function resizeDraft() {
  draft.style.height = 'auto';
  draft.style.height = draft.scrollHeight + 'px';
}

draft.oninput = () => {
  resizeDraft();
  if (draft.value.trim() && Date.now() - lastTyping > 2000) {
    lastTyping = Date.now();
    execute(() => api('typing', {room}));
  }
};
draft.onkeydown = event => {
  if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    $('composer').requestSubmit();
  }
};

$('composer').onsubmit = event => {
  event.preventDefault();
  const text = draft.value.trim();
  const file = $('file').files[0];
  if (sending || (!text && !file)) return;
  sending = true;
  draft.readOnly = true;
  execute(async () => {
    try {
      if (file) await api('attach', {room, text, filename:file.name, data:await encode(file)});
      else await api('post', {room, text});
      draft.value = '';
      resizeDraft();
      clearFile();
      search(false);
      await refresh();
      feed.scrollTop = feed.scrollHeight;
    } finally {
      sending = false;
      draft.readOnly = false;
      draft.focus();
    }
  });
};

document.body.classList.toggle('compact', sessionStorage.compact === 'true');
$('composer').inert = true;
heartbeat();
