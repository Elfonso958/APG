(() => {
  const groupsEl = document.getElementById('requestAircraftGroups');
  const form = document.getElementById('requestForm');
  if (!groupsEl || !form) return;
  const cateringServices = Array.isArray(window.charterRequestCateringServices) ? window.charterRequestCateringServices : [];
  const { parseTime, formatTime, estimateArrival } = window.CharterTiming;
  let nextGroup = 2;
  let aircraftGroups = [{ id: 'aircraft-1', aircraft_type: '', rows: [{}] }];
  const esc = value => String(value ?? '').replace(/[&<>"']/g, char => ({ '&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#39;' }[char]));
  const airport = value => String(value || '').trim().toUpperCase();
  const labels={date:'Operating date',dep:'From',arr:'To',std:'STD',sta:'STA',flight_type:'Flight type',passengers:'Passengers',baggage:'Baggage',catering:'Catering',notes:'Notes'};
  const rowInput = (group, row, rowIndex, key) => {
    const value=row[key] ?? '', data=`data-group="${group.id}" data-row="${rowIndex}" data-key="${key}"`;
    if (key === 'flight_type') return `<select ${data}><option value="Charter" ${value === 'Charter' || !value ? 'selected' : ''}>Charter</option><option value="Charter Positioning" ${value === 'Charter Positioning' ? 'selected' : ''}>Positioning</option></select>`;
    if (key === 'catering') return `<select ${data}><option value="">No catering selected</option>${cateringServices.map(item => `<option value="${esc(item)}" ${value === item ? 'selected' : ''}>${esc(item)}</option>`).join('')}</select>`;
    const placeholders={dep:'AKL',arr:'WLG',std:'0900',sta:'Auto',passengers:'e.g. 32',baggage:'Weight or details',notes:'Special requirements or flight notes'};
    return `<input ${key === 'date' ? 'type="date"' : ''} ${data} value="${esc(value)}" ${placeholders[key] ? `placeholder="${placeholders[key]}"` : ''} ${['dep','arr'].includes(key) ? 'class="request-airport-input" maxlength="4"' : ''} ${['std','sta'].includes(key) ? 'class="request-time-input" inputmode="numeric" maxlength="5"' : ''}>`;
  };
  const field=(group,row,index,key)=>`<label class="request-field request-field-${key}"><span>${labels[key]}${key === 'sta' ? '<small>Auto estimate</small>' : ''}</span>${rowInput(group,row,index,key)}</label>`;
  const render = () => {
    groupsEl.innerHTML=aircraftGroups.map((group,groupIndex)=>`<section class="request-aircraft-card" data-card="${group.id}">
      <div class="request-aircraft-header"><div class="request-aircraft-identity"><span class="request-aircraft-icon" aria-hidden="true">&#9992;</span><div><h4>Aircraft ${String(groupIndex+1).padStart(2,'0')}</h4><p>${group.rows.length} sector${group.rows.length === 1 ? '' : 's'} in this rotation</p></div></div>
      <label class="request-aircraft-select"><span>Aircraft type</span><select data-aircraft-group="${group.id}"><option value="">Choose aircraft type</option><option value="SF34" ${group.aircraft_type === 'SF34' ? 'selected' : ''}>Saab 340 &middot; SF34</option><option value="ATR72" ${group.aircraft_type === 'ATR72' ? 'selected' : ''}>ATR 72</option></select></label>
      <div class="request-aircraft-actions"><details class="request-copy-options"><summary>Duplicate aircraft</summary><div class="request-copy-panel"><label>Time offset (minutes)<input type="number" min="0" max="720" step="5" value="${group.copy_offset ?? 15}" data-offset-group="${group.id}"></label><button class="btn secondary" type="button" data-copy-group="${group.id}">Duplicate with flights</button></div></details>${aircraftGroups.length>1 ? `<button class="request-remove-aircraft" type="button" data-remove-group="${group.id}" aria-label="Remove aircraft ${groupIndex+1}">&#215;</button>` : ''}</div></div>
      <div class="request-sectors">${group.rows.map((row,index)=>`<section class="request-sector"><div class="request-sector-heading"><h5><span>${String(index+1).padStart(2,'0')}</span> Flight sector</h5><button class="request-remove-sector" type="button" data-remove-row="${group.id}:${index}" aria-label="Remove sector ${index+1} from aircraft ${groupIndex+1}">Remove</button></div><div class="request-route-fields">${['date','dep','arr','std','sta'].map(key=>field(group,row,index,key)).join('')}</div><div class="request-detail-fields">${['flight_type','passengers','baggage','catering','notes'].map(key=>field(group,row,index,key)).join('')}</div></section>`).join('')}</div>
      <button class="btn secondary request-add-sector" type="button" data-add-sector="${group.id}">+ Add flight sector</button>
    </section>`).join('');
    const summary=document.getElementById('requestPlanSummary'),count=aircraftGroups.reduce((total,group)=>total+group.rows.length,0);
    if (summary) summary.textContent=`${aircraftGroups.length} aircraft \u00b7 ${count} sector${count === 1 ? '' : 's'}`;
  };
  const getGroup = id => aircraftGroups.find(group => group.id === id);
  const calculate = (group, row) => { const arrival=estimateArrival(row,group.aircraft_type); if (arrival) { row.sta=arrival; row.calculated_sta=arrival; } };
  const shiftedDate = (dateText, days) => { if (!dateText || !days) return dateText || ''; const date = new Date(`${dateText}T00:00:00`); date.setDate(date.getDate() + days); return date.toISOString().slice(0, 10); };
  const copyRowWithOffset = (row, offset) => {
    const std = parseTime(row.std), sta = parseTime(row.sta);
    const copied = { ...row };
    if (std !== null) { copied.std = formatTime(std + offset); copied.date = shiftedDate(row.date, Math.floor((std + offset) / 1440)); }
    if (sta !== null) copied.sta = formatTime(sta + offset);
    return copied;
  };
  groupsEl.addEventListener('input', event => {
    const field=event.target, group=getGroup(field.dataset.group); if (!group) return;
    const row=group.rows[Number(field.dataset.row)]; row[field.dataset.key]=field.value;
    if (field.dataset.key === 'sta' && field.value !== row.calculated_sta) row.calculated_sta=null;
  });
  groupsEl.addEventListener('change', event => {
    const field=event.target;
    if (field.dataset.aircraftGroup) { const group=getGroup(field.dataset.aircraftGroup); group.aircraft_type=field.value; group.rows.forEach(row => calculate(group,row)); render(); return; }
    if (field.dataset.offsetGroup) { getGroup(field.dataset.offsetGroup).copy_offset = Number(field.value || 0); return; }
    const group=getGroup(field.dataset.group); if (!group) return;
    const row=group.rows[Number(field.dataset.row)]; row[field.dataset.key]=field.value;
    if (['dep','arr','std'].includes(field.dataset.key)) { calculate(group,row); render(); }
  });
  groupsEl.addEventListener('click', event => {
    const target=event.target.closest('button'); if (!target) return;
    if (target.dataset.addSector) { const group=getGroup(target.dataset.addSector), prior=group.rows.at(-1) || {}; group.rows.push({ date:prior.date || '', dep:prior.arr || '' }); render(); }
    if (target.dataset.copyGroup) { const source=getGroup(target.dataset.copyGroup), offset=Math.max(0, Number(source.copy_offset ?? 15) || 0); aircraftGroups.push({ id:`aircraft-${nextGroup++}`, aircraft_type:source.aircraft_type, copy_offset:offset, rows:source.rows.map(row => copyRowWithOffset(row, offset)) }); render(); }
    if (target.dataset.removeGroup) { aircraftGroups=aircraftGroups.filter(group => group.id !== target.dataset.removeGroup); render(); }
    if (target.dataset.removeRow) { const [groupId,index]=target.dataset.removeRow.split(':'); const group=getGroup(groupId); group.rows.splice(Number(index),1); if (!group.rows.length) group.rows.push({}); render(); }
  });
  document.getElementById('addRequestAircraft').addEventListener('click', () => { aircraftGroups.push({ id:`aircraft-${nextGroup++}`, aircraft_type:'', rows:[{}] }); render(); });
  form.addEventListener('submit', () => {
    const sectors=aircraftGroups.flatMap(group => group.rows.filter(row => row.date && row.dep && row.arr && row.std && row.sta).map(row => ({ ...row, dep:airport(row.dep), arr:airport(row.arr), aircraft_type:group.aircraft_type, aircraft_group:group.id })));
    document.getElementById('requestSectors').value=JSON.stringify(sectors);
  });
  render();
})();
