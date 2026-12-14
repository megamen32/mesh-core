"""Direct or mesh black-box canary. Requires openai, pillow, reportlab, espeak."""
import base64, io, math, subprocess, sys
from openai import OpenAI, APIStatusError
from PIL import Image, ImageDraw, ImageFont
from reportlab.pdfgen import canvas
from reportlab.lib.utils import ImageReader

client = OpenAI(base_url=sys.argv[1], api_key='synthetic-test', max_retries=0, timeout=300)
model = sys.argv[2]

def image(word):
    im = Image.new('RGB', (800, 200), 'white')
    ImageDraw.Draw(im).text((40, 50), word, font=ImageFont.truetype('DejaVuSans.ttf', 74), fill='black')
    out = io.BytesIO()
    im.save(out, 'PNG')
    return out.getvalue()

def pdf(pages, password=None):
    out = io.BytesIO()
    c = canvas.Canvas(out, pagesize=(600, 400), encrypt=password)
    for native, scan in pages:
        if native:
            c.setFont('Helvetica', 32)
            c.drawString(40, 310, native)
        if scan:
            c.drawImage(ImageReader(io.BytesIO(image(scan))), 30, 60, 480, 120)
        c.showPage()
    c.save()
    return out.getvalue()

def data(mime, raw):
    return 'data:' + mime + ';base64,' + base64.b64encode(raw).decode()

def file(raw):
    return {'type':'file','file':{'filename':'mixed.pdf','file_data':data('application/pdf',raw)}}

def picture(raw):
    return {'type':'image_url','image_url':{'url':data('image/png',raw)}}

def chat(parts, stream=False):
    res = client.chat.completions.create(model=model, messages=[{'role':'user','content':parts}], stream=stream, max_tokens=8 if 'vision' in sys.argv else 128)
    if not stream:
        return res.choices[0].message.content
    chunks = [c.choices[0] for c in res if c.choices]
    assert chunks[-1].finish_reason
    return ''.join(c.delta.content or '' for c in chunks)

def fails(part, code):
    try:
        chat([part])
    except APIStatusError as e:
        assert e.code == code, (e.code, e.message)
        return
    raise AssertionError(code)

if model == 'ocr':
    for pages in [[('NATIVE',''), ('','SCANNED'), ('BOTH','RASTER')], [('ALPHA',''),('BETA','')], [('', 'FIRST'),('', 'SECOND')]]:
        text = chat([file(pdf(pages))])
        print(text, flush=True)
        for i, words in enumerate(pages, 1):
            page = text.split(f'--- Page {i} ---')[1].split('--- Page ')[0]
            for word in filter(bool,words):
                assert page.count(word) == 1, page
    assert 'PICTURE' in chat([picture(image('PICTURE'))])
    fails(file(b'%PDF-corrupt'), 'corrupt_pdf')
    fails(file(pdf([('LOCKED','')], 'locked')), 'encrypted_pdf')
    fails(file(pdf([('PAGE','')]*33)), 'pdf_too_large')
    fails({'type':'image_url','image_url':{'url':'https://example.invalid/x'}}, 'invalid_media')
    if 'mistral' in sys.argv:
        from mistralai import Mistral
        m = Mistral(api_key='synthetic-test',server_url=sys.argv[1].removesuffix('/v1'))
        for key,url,words in [('document_url', data('application/pdf',pdf([('NATIVE',''),('','SCANNED')])),['NATIVE','SCANNED']),('image_url',data('image/png',image('PICTURE')),['PICTURE'])]:
            result = m.ocr.process(model=model,document={'type':key,key:url})
            assert len(result.pages)==len(words)
            for i,page in enumerate(result.pages):
                assert page.index==i and words[i] in page.markdown
            print('Mistral SDK PASS',key,words)
elif model == 'whisper-1':
    audio = subprocess.check_output(['espeak','--stdout','-s','135','Hello world. This is a speech recognition test.'])
    for _ in range(2):
        text = client.audio.transcriptions.create(model=model,file=('sample.wav',audio,'audio/wav'),language='en').text
        print(text, flush=True)
        assert 'world' in text.lower()
elif model == 'embedding-default':
    vectors = []
    for alias in (model,model+'-query'):
        v = client.embeddings.create(model=alias,input='test document',dimensions=2048).data[0].embedding
        assert len(v)==2048 and abs(math.hypot(*v)-1)<1e-5
        vectors.append(v)
    assert vectors[0] != vectors[1]
    try:
        client.embeddings.create(model=model,input='test',dimensions=17)
    except APIStatusError as e:
        assert e.code == 'invalid_dimensions'
    else:
        raise AssertionError('unsupported dimensions accepted')
else:
    vision = sys.argv[3] == 'vision'
    parts = [{'type':'text','text':'Read the word in the image. Only return that word.' if vision else 'Reply with the single word GREEN.'}]
    if vision:
        parts.append(picture(image('ORANGE')))
    fails({'type':'image_url','image_url':{'url':'https://example.invalid/x'}}, 'invalid_media')
    for stream in (False,True):
        text = chat(parts, stream)
        print(stream,text,flush=True)
        assert ('ORANGE' if vision else 'GREEN') in text.upper()
assert model in [m.id for m in client.models.list()]
print('SDK PASS',model)
