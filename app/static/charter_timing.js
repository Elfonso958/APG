/* Shared arrival estimate for new requests and charter edits. */
(() => {
  const airports = { AKL:[-37.008,174.792],WLG:[-41.327,174.805],CHC:[-43.489,172.532],DUD:[-45.928,170.198],IVC:[-46.412,168.313],ZQN:[-45.021,168.739],ROT:[-38.109,176.317],TRG:[-37.672,176.197],NPL:[-39.008,174.179],NPE:[-39.465,176.870],PMR:[-40.320,175.617],NSN:[-41.299,173.221],WSZ:[-41.739,171.580],TUO:[-38.740,176.084],GIS:[-38.663,177.978],KKE:[-35.262,173.912],WAG:[-39.962,175.025],TEU:[-45.533,167.650],TBU:[-21.241,-175.149],VAV:[-18.586,-173.962],HPA:[-19.777,-174.341] };
  const airport = value => String(value || '').trim().toUpperCase();
  const radians = value => value * Math.PI / 180;
  const parseTime = value => { const clean=String(value || '').trim().replace(':',''); if (!/^\d{3,4}$/.test(clean)) return null; const h=Number(clean.slice(0,-2)),m=Number(clean.slice(-2)); return h < 24 && m < 60 ? h*60+m : null; };
  const formatTime = value => { const time=((value%1440)+1440)%1440; return `${String(Math.floor(time/60)).padStart(2,'0')}${String(time%60).padStart(2,'0')}`; };
  const estimateArrival = (row, aircraftType) => {
    const start=parseTime(row.std),from=airports[airport(row.dep)],to=airports[airport(row.arr)];
    if (start === null || !from || !to || !aircraftType) return '';
    const angle=2*Math.asin(Math.sqrt(Math.sin((radians(to[0])-radians(from[0]))/2)**2+Math.cos(radians(from[0]))*Math.cos(radians(to[0]))*Math.sin((radians(to[1])-radians(from[1]))/2)**2));
    const minutes=(angle*3440.065/(['ATR72','AT72'].includes(aircraftType) ? 275 : 250))*60+12;
    return formatTime(start+Math.ceil(minutes/5)*5);
  };
  window.CharterTiming={parseTime,formatTime,estimateArrival};
})();
