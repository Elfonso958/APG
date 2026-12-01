(() => {
  const form=document.getElementById('requestEditForm');
  if (!form) return;
  const fields=[...form.querySelectorAll('[data-i][data-k]')];
  const sectorAt=index=>Object.fromEntries(fields.filter(field=>field.dataset.i===index).map(field=>[field.dataset.k,field.value]));
  const calculate=index=>{
    const sector=sectorAt(index),sta=fields.find(field=>field.dataset.i===index && field.dataset.k==='sta');
    const arrival=window.CharterTiming.estimateArrival(sector,sector.aircraft_type);
    if (arrival) { sta.value=arrival; sta.setCustomValidity(''); }
    else if (sta) { sta.value=''; sta.placeholder='Enter STA manually'; }
  };
  form.addEventListener('change',event=>{
    const field=event.target;
    if (field.dataset.i!==undefined && ['dep','arr','std','aircraft_type'].includes(field.dataset.k)) calculate(field.dataset.i);
  });
  form.addEventListener('submit',()=>{
    const indices=[...new Set(fields.map(field=>field.dataset.i))];
    document.getElementById('requestEditSectors').value=JSON.stringify(indices.map(sectorAt));
  });
})();
