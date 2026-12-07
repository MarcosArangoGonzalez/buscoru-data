/** Parser de una línea CSV (RFC 4180, sin saltos de línea dentro de campos). */
export function parseCsvLine(line) {
  const out = [];
  let i = 0;
  const n = line.length;
  while (i <= n) {
    if (line[i] === '"') {
      let v = '';
      i++;
      while (i < n) {
        if (line[i] === '"') {
          if (line[i + 1] === '"') {
            v += '"';
            i += 2;
          } else {
            i++;
            break;
          }
        } else v += line[i++];
      }
      out.push(v);
      if (line[i] === ',') i++;
      else break;
    } else {
      const j = line.indexOf(',', i);
      if (j === -1) {
        out.push(line.slice(i).replace(/\r$/, ''));
        break;
      }
      out.push(line.slice(i, j));
      i = j + 1;
      if (i === n) {
        out.push('');
        break;
      }
    }
  }
  return out;
}
