'use strict';

const $ = selector => document.querySelector(selector);
const panels = document.querySelectorAll('[data-panel]');
const phases = document.querySelectorAll('.scenario button');
// Short display titles. IDs, tutorials, classes and durations come from the packaged catalog.
const titles = {
  redundancy: 'Perte d’un nœud', restart: 'Redémarrage d’un nœud', persistence: 'Persistance des données',
  backup: 'Sauvegarde à chaud', rolling: 'Redémarrage progressif', wire: 'Versions du protocole',
  baseline: 'Réservation des partitions', topology: 'Perte d’une zone', states: 'États du cluster',
  consistency: 'Niveaux de cohérence', 'split-heal': 'Réunion après une coupure', 'split-brain': 'Protection contre une scission',
  conflicts: 'Résolution des conflits', lite: 'Membre sans stockage', doctor: 'Diagnostic du cluster',
  merkle: 'Réparation par arbres de Merkle', map: 'Map distribuée', 'entry-processor': 'Traitement atomique',
  affinity: 'Clés d’affinité', mapstore: 'Persistance avec JDBC', queries: 'Requêtes distribuées',
  expiry: 'Expiration et éviction', offheap: 'Stockage hors tas', listeners: 'Écoute des changements',
  'near-cache': 'Cache de proximité', serializers: 'Évolution des schémas', 'cp-lock': 'Verrou distribué',
  'cp-raft': 'Élection Raft', 'cp-transactions': 'Virements transactionnels', 'cp-semaphore': 'Limite partagée réglable', 'cp-reference': 'Référence atomique', 'cp-latch': 'Compte à rebours', metrics: 'Métriques et traces',
  files: 'Fichiers partagés', directories: 'Déplacement de répertoire', 'files-on-disk': 'Blocs sur disque',
  'files-dedup': 'Déduplication des blocs', 'files-stats': 'Statistiques de stockage', 'files-copies': 'Copies des fichiers',
  encryption: 'Chiffrement côté client', 'secure-cluster': 'Authentification mutuelle', 'client-rights': 'Droits des clients',
  'server-extension': 'Extension du serveur',
  'executor-service': 'ExecutorService sur deux JVM',
  compute: 'Exécution distribuée', failover: 'Reprise d’une tâche', var: 'VaR par Monte-Carlo',
  'batch-monte-carlo': 'Monte-Carlo par lots, un million de points',
  'var-detached': 'VaR après le départ du client', payments: 'Paiements après le départ du client',
  dataset: 'Premiers pas avec Dataset', 'dataset-actions': 'Actions et échantillonnage', 'dataset-locality': 'Localité des tâches',
  'dataset-copartition': 'Jointure sans redistribution', 'dataset-shared': 'Variables partagées', 'dataset-cache': 'Mise en cache',
  'dataset-shuffle': 'Redistribution sur disque', 'dataset-jobs': 'Suivi des jobs', 'dataset-adaptive': 'Exécution adaptative',
  'dataset-io': 'Parquet, JDBC et CSV', 'sql-parquet': 'Synthèse SQL d’un fichier Parquet',
  'stream-windows': 'Fenêtres temporelles', 'stream-exactly-once': 'Traitement exactement une fois',
  'stream-io': 'Sources et destinations', plan: 'Plan par étapes', durable: 'File répliquée', detached: 'Calcul détaché',
  publication: 'Lecture après reconnexion', cron: 'Tâches périodiques', schedules: 'Fréquence ou délai',
  service: 'Bascule de service', deploy: 'Déploiement d’applications', python: 'Calcul avec GraalPy', arrow: 'CPython et Arrow',
  'client-v1': 'Protocole HTTP', nuntius: 'Client Nuntius', 'replicated-map': 'Map répliquée', queue: 'File de travaux',
  topic: 'Reprise d’un abonnement', counter: 'Compteur distribué', set: 'Ensemble partagé', ids: 'Identifiants ordonnés',
  rostra: 'Rostra · chat distribué', 'web-console': 'Console web',
  'spring-cache': 'Cache Spring', jcache: 'Cache JCache (javax.cache)', multimap: 'Plusieurs valeurs par clé',
  list: 'Liste ordonnée', 'ring-buffer': 'Journal borné', objects: 'Inventaire des objets',
  'distributed-stream': 'Dataset façon Stream Java', 'durable-batch': 'Clôture durable',
  'durable-command': 'Clôture en ligne de commande', 'batch-recovery': 'Reprise d’une clôture',
  workflow: 'Workflow de bout en bout', 'workflow-yaml': 'Workflow en YAML'
};
const states = { idle: 'Prête', running: 'En cours', stopping: 'Arrêt…', stopped: 'Arrêtée',
  timeout: 'Délai dépassé', skipped: 'Ignorée', failed: 'Échec', passed: 'Réussie' };
const hints = {
  failed: 'La démo a échoué. Consultez le terminal de la galerie pour le détail de l’erreur.',
  skipped: 'Prérequis manquant. Les instructions d’installation figurent dans la sortie.',
  timeout: 'La galerie a arrêté la démo après deux minutes.'
};
const preview = [
  'Chaque entrée possède une copie sur un autre nœud.',
  'Le troisième nœud s’arrête brutalement. Des copies manquent.',
  'Les deux survivants recréent les copies et relisent les données.'
];
let catalog, themes, selected, last, timer, replay, busy = false;

function node(tag, value) {
  const element = document.createElement(tag);
  element.textContent = value;
  return element;
}

async function api(path, method = 'GET') {
  const response = await fetch('/api/' + path, { method, headers: { 'X-Legio-Gallery': '1' } });
  if (response.status === 409) throw Error('L’exécution a changé dans un autre onglet.');
  if (!response.ok) throw Error('La galerie ne peut pas traiter la demande. Vérifiez le terminal.');
  if (method === 'GET') return path.startsWith('source/') ? response.text() : response.json();
}

function report(error) {
  $('#error').hidden = false;
  $('#error').textContent = error instanceof TypeError
    ? 'Connexion à la galerie interrompue. Vérifiez le terminal et rechargez la page.' : error.message;
}

function drawer(open) {
  $('#catalog').classList.toggle('open', open);
  $('#overlay').hidden = !open;
  $('main').inert = open;
  if (open) $('#query').focus();
}

function normalize(text) {
  return text.toLowerCase().normalize('NFD').replace(/\p{M}/gu, '').replaceAll('œ', 'oe');
}

function filter() {
  const search = normalize($('#query').value.trim());
  const theme = $('#theme').value;
  const list = $('#list');
  list.replaceChildren();
  let count = 0;
  for (const group of themes) {
    if (theme && theme !== group) continue;
    const entries = catalog.filter(d => d.theme === group &&
      normalize([group, d.title, d.id, d.type, d.summary].join(' ')).includes(search));
    if (!entries.length) continue;
    const heading = node('h3', group);
    heading.append(node('span', entries.length));
    list.append(heading);
    count += entries.length;
    for (const entry of entries) {
      const link = node('a', entry.title);
      link.href = '#' + entry.id;
      link.title = entry.id;
      if (entry.id === selected.id) link.setAttribute('aria-current', 'page');
      link.onclick = () => drawer(false);
      list.append(link);
    }
  }
  $('#count').textContent = count + (count > 1 ? ' démos' : ' démo');
  if (!count) {
    const reset = node('button', 'Effacer les filtres');
    reset.onclick = () => {
      $('#query').value = $('#theme').value = '';
      filter();
    };
    list.append(node('p', 'Aucune démo trouvée.'), reset);
  }
  list.scrollTop = 0;
}

function choose() {
  const name = location.hash.slice(1) || last.id || 'redundancy';
  selected = catalog.find(d => d.id === name) || catalog.find(d => d.id === 'redundancy');
  const { id, title, type, theme, summary, duration } = selected;
  document.title = title + ' · Legio';
  $('article').hidden = false;
  $('h1').textContent = title;
  $('#domain').textContent = theme;
  $('#name').textContent = id;
  $('#cluster').hidden = id !== 'redundancy';
  $('#summary').textContent = id === 'redundancy'
    ? 'Que deviennent 1 000 entrées quand un des trois nœuds tombe en panne ? Suivez la reconstruction des copies et vérifiez les données sur les deux nœuds restants.'
    : summary.replaceAll('\u0060', '');
  $('#prerequisites').hidden = id !== 'arrow';
  $('#prerequisites').textContent = 'Prérequis · CPython avec NumPy, pandas et PyArrow (LEGIO_PYTHON ou python3).';
  $('#duration').textContent = duration === 'variable' ? 'Durée variable' : duration.replace('~', '≈ ');
  $('#filename').textContent = type.split('.').pop() + '.java';
  $('#command').textContent = './gradlew demo -Pdemo=' + id;
  $('#java').replaceChildren();
  replay = null;
  filter();
  if (!$('[aria-current]')) {
    $('#query').value = $('#theme').value = '';
    filter();
  }
  $('[aria-current]')?.scrollIntoView({ block: 'nearest' });
  panel('events');
  render();
  window.scrollTo(0, 0);
}

function active() {
  return last.state === 'running' || last.state === 'stopping';
}

function render() {
  const run = last.id === selected.id ? last : { state: 'idle', lines: [] };
  const { state, lines } = run;
  const other = active() && last.id !== selected.id;
  $('#active').hidden = !other;
  $('#active').href = '#' + last.id;
  $('#active').textContent = last.id + ' en cours';
  const launch = $('#launch');
  launch.disabled = busy || other || state === 'stopping';
  const icon = state === 'idle' ? 'play' : active() ? 'stop' : 'again';
  launch.innerHTML = '<svg><use href="#' + icon + '"/></svg>';
  launch.append(icon === 'play' ? 'Lancer la démo' : icon === 'stop' ? 'Arrêter' : 'Relancer');
  $('#status').dataset.state = state;
  $('#status').textContent = states[state] + (run.elapsed ? ' · ' + (run.elapsed / 1000).toFixed(1).replace('.', ',') + ' s' : '');
  $('#hint').hidden = !hints[state];
  $('#hint').textContent = hints[state] || '';
  if (selected.id === 'redundancy') drawCluster(run);
  const output = lines.join('\n');
  const link = $('#rostraLink');
  const target = selected.id === 'rostra' && state === 'running'
    && output.match(/^Rostra • (http:\/\/127\.0\.0\.1:\d{1,5}\/)$/m);
  link.hidden = !target;
  if (target) link.href = target[1];
  if (state === 'timeout' && selected.id === 'rostra') $('#hint').textContent = 'Session terminée après 30 minutes.';
  if ($('#events').dataset.key === [last.run, selected.id, state, lines.length].join('/')) return;
  $('#events').dataset.key = [last.run, selected.id, state, lines.length].join('/');
  const empty = state === 'idle' ? 'Lancez la démo pour suivre ses étapes et ses résultats ici.'
    : active() ? 'Démarrage de la JVM…' : 'Aucune sortie.';
  $('#raw').textContent = output || empty;
  const events = $('#events');
  events.replaceChildren();
  let block;
  let index = 0;
  for (const line of lines) {
    if (line.startsWith('==> ')) {
      const heading = node('h4', line.slice(4));
      heading.prepend(node('span', ++index));
      block = node('pre', '');
      events.append(heading, block);
    } else if (line && !line.startsWith('Demo ')) {
      if (!block) {
        block = node('pre', '');
        events.append(block);
      }
      block.append(line + '\n');
    }
  }
  if (!events.childElementCount) events.append(node('p', empty));
}

// Use the demo's actual clusterInfo snapshots, risk count and verified reads. The middle
// state can be shorter than a poll interval, so keep every observed phase available for replay.
// The demo title also reads "redundancy SAFE": only count the clusterInfo header lines.
function drawCluster(run) {
  const text = run.lines.join('\n');
  const risk = text.match(/redundancy AT_RISK: (\d+) partitions/);
  const safe = text.match(/, redundancy SAFE$/gm)?.length || 0;
  const initial = text.match(/3 members, ([\d,]+) entries/);
  const found = text.match(/node 2 reads ([\d,]+) of the ([\d,]+) entries/);
  const observed = safe === 2 ? 2 : risk ? 1 : safe ? 0 : -1;
  const plan = run.state === 'idle';
  const step = replay ?? Math.max(observed, 0);
  $('#cluster').classList.toggle('live', run.state === 'running');
  $('#mode').textContent = plan ? 'Aperçu' : run.state === 'running' ? 'En direct' : 'États observés';
  $('#health').textContent = !plan && observed < 0 ? '—' : step === 1 ? 'AT_RISK' : 'SAFE';
  $('#cluster').dataset.phase = step;
  $('#thirdLabel').textContent = step === 0 ? 'Nœud 3' : 'Nœud 3 · hors ligne';
  $('#picture').textContent = step === 0 ? 'Trois nœuds reliés' : 'Deux nœuds reliés, le troisième est hors ligne';
  $('#metric').textContent = step === 1 && risk ? risk[1] : step === 2 && found ? found[1].replace(',', ' ')
    : plan ? '1 000' : initial ? initial[1].replace(',', ' ') : '—';
  $('#unit').textContent = step === 1 && risk ? 'partitions à risque' : step === 2 && found ? 'entrées relues' : 'entrées';
  phases.forEach((button, index) => {
    const seen = index <= observed;
    button.disabled = !plan && (!seen || active());
    button.setAttribute('aria-pressed', index === step && (plan || seen));
    button.classList.toggle('seen', seen);
    button.querySelector('small').textContent = index === 1 && risk ? risk[1] + ' partitions ont perdu une copie après la panne.'
      : index === 2 && found ? found[1].replace(',', ' ') + ' entrées sur ' + found[2].replace(',', ' ') + ' relues par le nœud 2.'
      : preview[index];
  });
}

async function update() {
  clearTimeout(timer);
  try {
    const snapshot = await api('run');
    if (busy) return;
    if (snapshot.run !== last.run) replay = null;
    const changed = snapshot.run !== last.run || snapshot.state !== last.state || active();
    last = snapshot;
    if (changed) render();
  } catch (error) {
    report(error);
  } finally {
    if (!busy) timer = setTimeout(update, active() ? 200 : 3000);
  }
}

async function toggle() {
  busy = true;
  clearTimeout(timer);
  $('#launch').disabled = true;
  $('#error').hidden = true;
  try {
    await api(active() ? 'stop/' + last.run : 'start/' + selected.id, 'POST');
    panel('events');
    replay = null;
  } catch (error) {
    report(error);
  } finally {
    busy = false;
    await update();
    render();
  }
}

function highlight(code) {
  // Comments, text blocks, literals and keywords. User-visible content always stays text.
  const tokens = /(\/\/[^\n]*|\/\*[\s\S]*?\*\/)|("""[\s\S]*?"""|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')|\b(package|import|public|private|static|final|class|enum|record|void|new|throw|throws|try|catch|finally|return|var|if|else|for|while|long|double|int|boolean|true|false|null|extends|implements|switch|case|break|continue)\b/g;
  const fragment = document.createDocumentFragment();
  let start = 0;
  for (const token of code.matchAll(tokens)) {
    fragment.append(code.slice(start, token.index));
    const span = node('span', token[0]);
    span.className = token[1] ? 'comment' : token[2] ? 'literal' : 'keyword';
    fragment.append(span);
    start = token.index + token[0].length;
  }
  fragment.append(code.slice(start));
  $('#java').replaceChildren(fragment);
  $('#java').scrollTop = 0;
}

async function panel(name) {
  for (const button of panels) {
    const current = name === button.dataset.panel;
    button.setAttribute('aria-pressed', current);
    $('#' + button.dataset.panel).hidden = !current;
  }
  if (name === 'source' && !$('#java').textContent) {
    const id = selected.id;
    try {
      const code = await api('source/' + id);
      if (selected.id === id) highlight(code);
    } catch (error) {
      report(error);
    }
  }
}

async function copy(button, selector) {
  try {
    await navigator.clipboard.writeText($(selector).textContent);
    const previous = button.innerHTML;
    button.textContent = 'Copié';
    button.disabled = true;
    setTimeout(() => { button.innerHTML = previous; button.disabled = false; }, 1300);
  } catch {
    report(Error('Copie indisponible. Sélectionnez le texte pour le copier manuellement.'));
  }
}

async function init() {
  [catalog, last] = await Promise.all([api('catalog'), api('run')]);
  for (const entry of catalog) entry.title = titles[entry.id] || entry.id;
  // The catalog comes theme by theme, in the order to show.
  themes = [...new Set(catalog.map(d => d.theme))];
  for (const theme of themes) $('#theme').add(new Option(theme));
  $('#query').oninput = $('#theme').onchange = filter;
  $('#open').onclick = () => drawer(true);
  $('#dismiss').onclick = $('#overlay').onclick = () => drawer(false);
  document.onkeydown = event => { if (event.key === 'Escape') drawer(false); };
  $('#launch').onclick = toggle;
  $('#showCode').onclick = async () => {
    await panel('source');
    $('#workspace').scrollIntoView({block: 'start'});
    $('[data-panel=source]').focus({ preventScroll: true });
  };
  $('#copySource').onclick = event => copy(event.currentTarget, '#java');
  $('#copyCommand').onclick = event => copy(event.currentTarget, '#command');
  for (const button of panels) button.onclick = () => panel(button.dataset.panel);
  phases.forEach((button, index) => {
    button.onclick = () => { replay = index; render(); };
  });
  window.onhashchange = choose;
  choose();
  timer = setTimeout(update, active() ? 200 : 3000);
}

init().catch(report);
