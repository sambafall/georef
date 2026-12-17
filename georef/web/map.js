const el = id => document.getElementById(id);
const map = L.map('map', {minZoom: 8, maxZoom: 18}).setView([45.8, 4.7], 10);
const dots = L.featureGroup().addTo(map);
const names = L.layerGroup().addTo(map);
const coords = f => [...f.geometry.coordinates].reverse();
const normal = text => text.normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase();
let stations = [], selected = null, last = '', initial = true;
let historyToken = 0;
const clock = new Intl.DateTimeFormat('fr-FR', {timeStyle:'medium'});

async function get(url) {
  const response = await fetch(url, {signal: AbortSignal.timeout(8000)});
  if (!response.ok) throw Error(response.status);
  return response.json();
}

async function base() {
  const data = await get('/map/communes.geojson');
  const towns = L.geoJSON(data, {
    interactive:false, style:{fillColor:'#fafbf7', fillOpacity:1, color:'#c3d6d3',weight:1}
  }).addTo(map);
  towns.bringToBack();
  map.attributionControl.addAttribution('<a href="https://geo.api.gouv.fr/">API Découpage administratif</a>');
  const cities = ['Lyon','Tarare','Villefranche-sur-Saône','Condrieu','Givors','Thizy-les-Bourgs',
    'Belleville-en-Beaujolais','L’Arbresle','Mornant','Meyzieu','Amplepuis'];
  function labels() {
    names.clearLayers();
    towns.eachLayer(layer => {
      const city = layer.feature.properties.nom;
      if (map.getZoom() < 12 && !cities.includes(city)) return;
      if (!map.getBounds().contains(layer.getBounds().getCenter())) return;
      const label = document.createElement('span');
      label.textContent = city;
      const icon = L.divIcon({className:'place', html:label, iconSize:null});
      L.marker(layer.getBounds().getCenter(),{icon,interactive:false,keyboard:false}).addTo(names);
    });
  }
  labels();
  map.on('moveend', labels);
}

async function details(f) {
  const token = ++historyToken;
  const p = f.properties;
  el('card').hidden = false;
  el('revision').textContent = 'Révision ' + p.revision;
  el('address').textContent = p.label;
  el('station').textContent = p.station_id;
  el('coords').textContent = coords(f).map(n => n.toFixed(5)).join(' · ');
  el('timeline').textContent = 'Chargement…';
  try {
    const rows = await get('/api/stations/' + encodeURIComponent(p.station_id) + '/history');
    if (token !== historyToken) return;
    el('timeline').replaceChildren(...rows.map(r => {
      const li = document.createElement('li');
      li.textContent = new Date(r.valid_from).toLocaleDateString('fr-FR') + ' · ' + r.label;
      return li;
    }));
  } catch {
    if (token === historyToken) el('timeline').textContent = 'Historique indisponible';
  }
}

function choose(f) {
  selected = f.properties.station_id;
  draw(false);
  map.setView(coords(f), Math.max(map.getZoom(), 13), {animate:false});
  const card = el('card');
  const size = map.getSize();
  if (size.x < 790) map.panBy([0, (size.y - card.offsetHeight) / 2 - size.y / 2 - 25], {animate:false});
  el('list').querySelector('.active')?.scrollIntoView({block:'nearest'});
}

function draw(fit) {
  dots.clearLayers();
  const term = normal(el('search').value.trim());
  const rows = stations.filter(({properties:p}) => normal(p.label + ' ' + p.station_id).includes(term));
  const active = rows.find(f => f.properties.station_id === selected);
  if (!active) {
    selected = null;
    el('card').hidden = true;
  }
  el('count').textContent = rows.length + (rows.length === 1 ? ' station' : ' stations');
  let selectedDot;
  el('list').replaceChildren(...rows.map(f => {
    const p = f.properties;
    const label = document.createElement('span');
    label.textContent = p.label;
    const dot = L.circleMarker(coords(f), {radius:f === active ? 9 : 6, color:'white',
      weight:1.5, fillColor:f === active ? '#f67a35' : '#047866', fillOpacity:0.94})
      .bindTooltip(label).on('click', () => choose(f)).addTo(dots);
    const button = document.createElement('button');
    if (f === active) {
      button.className = 'active';
      selectedDot = dot;
    }
    const key = document.createElement('small');
    key.textContent = p.station_id + '  ·  R' + p.revision;
    button.append(p.label,key);
    button.onclick = () => choose(f);
    return button;
  }));
  selectedDot?.bringToFront();
  if (active) details(active);
  if (fit && rows.length) map.fitBounds(rows.map(coords),{padding:[35,35],maxZoom:14,animate:false});
}

async function poll() {
  try {
    const data = await get('/api/stations');
    const signature = JSON.stringify(data);
    if (signature !== last) {
      stations = data.features;
      el('area').textContent = data.synthetic ? 'Démonstration · données fictives' : 'Rhône · 69';
      draw(initial);
      initial = !stations.length;
      last = signature;
    }
    el('status').className = '';
    el('status').textContent = '● Actualisé à ' + clock.format(new Date());
  } catch {
    el('status').className = 'error';
    el('status').textContent = 'Connexion interrompue';
  } finally {
    setTimeout(poll, 5000);
  }
}

L.DomEvent.disableClickPropagation(el('card'));
L.DomEvent.disableScrollPropagation(el('card'));
el('search').oninput = () => draw(true);
el('reset').onclick = () => { el('search').value = ''; selected = null; draw(true); };
el('close').onclick = () => { selected = null; draw(false); };
base().catch(() => { map.attributionControl.addAttribution('Fond communal indisponible'); });
poll();
