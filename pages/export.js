// The report is self-contained. Paint one 16:9 page at a time, without
// uploading any financial information to a PDF conversion service.
async function loadPDF() {
  if (window.PDFLib) return window.PDFLib;
  const script = document.createElement('script');
  script.src = new URL('./runtime/pdf-lib.min.js', import.meta.url).href;
  await new Promise((resolve, reject) => {
    script.onload = resolve;
    script.onerror = reject;
    document.head.append(script);
  });
  return window.PDFLib;
}

function linksOn(slide) {
  if (!slide.querySelector('a')) return [];
  const hidden = slide.hidden;
  slide.hidden = false;
  const page = slide.getBoundingClientRect();
  const links = Array.from(slide.querySelectorAll('a[href^="https://"]'), link => {
    const rect = link.getBoundingClientRect();
    return {
      href: link.href,
      bounds: [(rect.left-page.left)*.75, (page.bottom-rect.bottom)*.75,
               (rect.right-page.left)*.75, (page.bottom-rect.top)*.75],
    };
  });
  slide.hidden = hidden;
  return links;
}

async function paint(canvas, style, slide) {
  const copy = slide.cloneNode(true);
  copy.hidden = false;
  const xml = new XMLSerializer().serializeToString(copy);
  const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="${canvas.width}" height="${canvas.height}" viewBox="0 0 1280 720">
    <foreignObject width="1280" height="720">
      <body xmlns="http://www.w3.org/1999/xhtml" class="deck">
        ${style}<style>main{zoom:1}.page{margin:0;box-shadow:none}</style>
        <main class="${slide.parentElement.className}">${xml}</main>
      </body>
    </foreignObject>
  </svg>`;
  const image = new Image();
  image.src = 'data:image/svg+xml;charset=utf-8,' + encodeURIComponent(svg);
  await image.decode();
  const ctx = canvas.getContext('2d', {willReadFrequently: true});
  ctx.clearRect(0, 0, canvas.width, canvas.height);
  ctx.drawImage(image, 0, 0);
  if (!ctx.getImageData(10, 10, 1, 1).data[3]) throw Error('Empty report page');
  const blob = await new Promise(resolve => canvas.toBlob(resolve, 'image/jpeg', .94));
  return blob.arrayBuffer();
}

export async function createPDF(doc, report, progress) {
  const {PDFDocument, PDFName, PDFString} = await loadPDF();
  const pdf = await PDFDocument.create();
  pdf.setTitle(report.name + ' · ' + report.period + ' 季度业绩报告');
  pdf.setCreator('Earnings Digest Studio');
  const canvas = document.createElement('canvas');
  canvas.width = 2560;
  canvas.height = 1440;
  const style = new XMLSerializer().serializeToString(doc.querySelector('style'));
  const slides = doc.querySelectorAll('.page');
  if (slides.length !== report.pages) throw Error('Page count mismatch');
  for (const [index, slide] of slides.entries()) {
    progress(index + 1);
    const links = linksOn(slide);
    const image = await pdf.embedJpg(await paint(canvas, style, slide));
    const page = pdf.addPage([960, 540]);
    page.drawImage(image, {x: 0, y: 0, width: 960, height: 540});
    if (links.length) {
      const annotations = links.map(({bounds, href}) => pdf.context.register(pdf.context.obj({
        Type: 'Annot', Subtype: 'Link', Rect: bounds, Border: [0, 0, 0],
        A: {S: 'URI', URI: PDFString.of(href)},
      })));
      page.node.set(PDFName.of('Annots'), pdf.context.obj(annotations));
    }
  }
  canvas.width = canvas.height = 0;
  return new Blob([await pdf.save()], {type: 'application/pdf'});
}
