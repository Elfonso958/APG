(() => {
  const input=document.getElementById('charterRequestSearch');
  if (!input) return;
  const clear=document.getElementById('charterSearchClear');
  const count=document.getElementById('charterSearchCount');
  const empty=document.getElementById('charterSearchEmpty');
  const normalize=value=>String(value || '').normalize('NFKD').replace(/\p{M}/gu,'').toLowerCase().replace(/[^\p{L}\p{N}]+/gu,' ').trim();
  const entries=[...document.querySelectorAll('[data-charter-card]')].map(card=>({card,text:normalize(`${card.dataset.charterSearch} ${card.textContent}`)}));
  const filter=()=>{
    const terms=normalize(input.value).split(' ').filter(Boolean);
    let matches=0;
    entries.forEach(({card,text})=>{
      const visible=terms.every(term=>text.includes(term));
      card.hidden=!visible;
      if (visible) matches++;
    });
    clear.hidden=!input.value;
    count.textContent=terms.length ? `${matches} of ${entries.length} charters` : `${entries.length} charter${entries.length === 1 ? '' : 's'} in this tab`;
    empty.hidden=!terms.length || matches>0 || entries.length===0;
  };
  input.addEventListener('input',filter);
  input.addEventListener('search',filter);
  clear.addEventListener('click',()=>{input.value='';filter();input.focus();});
  filter();
})();
