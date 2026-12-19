import * as THREE from 'three';

interface ScenePose {
  x: number;
  y: number;
  scale: number;
  rx: number;
  ry: number;
  rz: number;
  scatter: number;
}

const POSES: ScenePose[] = [
  { x: 0.22, y: -0.025, scale: 1, rx: 0.52, ry: -0.22, rz: -0.12, scatter: 1 },
  { x: -0.22, y: -0.005, scale: 1.08, rx: 0.92, ry: 1.25, rz: 0.17, scatter: 1.18 },
  { x: 0.22, y: -0.035, scale: 1.03, rx: 0.82, ry: 6.05, rz: -0.04, scatter: 0.96 },
  { x: -0.22, y: -0.025, scale: 1.02, rx: 0.48, ry: 6.48, rz: 0.1, scatter: 1 },
];

const COFFEE_TONES = [
  { center: '#c38d52', middle: '#b17439', edge: '#794320', foam: '#fff1d7' },
  { center: '#8c5537', middle: '#6d3926', edge: '#45271d', foam: '#ead0b0' },
  { center: '#a1aa6a', middle: '#849453', edge: '#4b6539', foam: '#f7ecd0' },
];

interface FloatingBean {
  object: THREE.Group;
  angle: number;
  radius: number;
  phase: number;
}

/** A real-time coffee cup with scroll-driven composition and drink selection. */
export class CoffeeScene {
  private readonly renderer: THREE.WebGLRenderer;
  private readonly scene = new THREE.Scene();
  private readonly camera = new THREE.PerspectiveCamera(40, 1, 0.1, 100);
  private readonly assembly = new THREE.Group();
  private readonly cup = new THREE.Group();
  private readonly ceramic: THREE.MeshPhysicalMaterial;
  private readonly coffee: THREE.MeshStandardMaterial;
  private readonly coffeeTextures: THREE.CanvasTexture[];
  private readonly steam: THREE.ShaderMaterial;
  private readonly environment: THREE.WebGLRenderTarget;
  private readonly textures: THREE.Texture[] = [];
  private readonly beans: FloatingBean[] = [];
  private readonly targetColor = new THREE.Color('#31564d');
  private readonly pointer = new THREE.Vector2();
  private readonly smoothPointer = new THREE.Vector2();
  private readonly current = { ...POSES[0] };
  private progress = 0;
  private paused = false;
  private elapsed = 0;
  private previousTime = 0;
  private frame = 0;
  private viewportWidth = 1;
  private viewportHeight = 1;

  constructor(private readonly canvas: HTMLCanvasElement) {
    this.renderer = new THREE.WebGLRenderer({ canvas, alpha: true, antialias: true, powerPreference: 'high-performance' });
    this.renderer.setClearColor(0x000000, 0);
    this.renderer.outputColorSpace = THREE.SRGBColorSpace;
    this.renderer.toneMapping = THREE.ACESFilmicToneMapping;
    this.renderer.toneMappingExposure = 1.05;
    this.camera.position.set(0, 0, 9.5);

    this.environment = this.createStudioEnvironment();
    this.scene.environment = this.environment.texture;
    this.scene.add(new THREE.HemisphereLight(0xfff3dc, 0xa28b72, 1.5));
    const keyLight = new THREE.DirectionalLight(0xfff1df, 2.3);
    keyLight.position.set(-4, 6, 6);
    const fillLight = new THREE.DirectionalLight(0xffd8ab, 0.9);
    fillLight.position.set(5, 3, -4);
    this.scene.add(keyLight, fillLight);

    this.ceramic = new THREE.MeshPhysicalMaterial({
      color: this.targetColor, metalness: 0.05, roughness: 0.27,
      clearcoat: 0.8, clearcoatRoughness: 0.16, envMapIntensity: 0.8,
    });
    this.coffeeTextures = COFFEE_TONES.map(tones => this.createCoffeeTexture(tones));
    this.coffee = new THREE.MeshStandardMaterial({ map: this.coffeeTextures[0], roughness: 0.42, envMapIntensity: 0.4 });
    this.steam = this.createSteamMaterial();
    this.buildCup();
    this.buildBeans();
    this.assembly.add(this.cup);
    this.scene.add(this.assembly);

    this.resize();
    window.addEventListener('resize', this.resize, { passive: true });
    window.addEventListener('pointermove', this.onPointerMove, { passive: true });
    document.addEventListener('pointerleave', this.resetPointer);
    this.frame = requestAnimationFrame(this.animate);
  }

  setProgress(value: number): void {
    this.progress = THREE.MathUtils.clamp(value, 0, 1);
  }

  setPaused(value: boolean): void {
    this.paused = value;
  }

  setDrink(index: number, color: string): void {
    this.targetColor.set(color);
    this.coffee.map = this.coffeeTextures[index];
    this.coffee.needsUpdate = true;
  }

  dispose(): void {
    cancelAnimationFrame(this.frame);
    window.removeEventListener('resize', this.resize);
    window.removeEventListener('pointermove', this.onPointerMove);
    document.removeEventListener('pointerleave', this.resetPointer);

    const geometries = new Set<THREE.BufferGeometry>();
    const materials = new Set<THREE.Material>();
    this.scene.traverse(object => {
      if (object instanceof THREE.Mesh) {
        geometries.add(object.geometry);
        if (Array.isArray(object.material)) object.material.forEach(material => materials.add(material));
        else materials.add(object.material);
      }
    });
    geometries.forEach(geometry => geometry.dispose());
    materials.forEach(material => material.dispose());
    this.textures.forEach(texture => texture.dispose());
    this.environment.dispose();
    this.renderer.dispose();
  }

  private createStudioEnvironment(): THREE.WebGLRenderTarget {
    const studio = new THREE.Scene();
    studio.background = new THREE.Color(0xb4a99a);

    const panel = (width: number, height: number, position: [number, number, number], color: number, intensity: number): void => {
      const light = new THREE.Mesh(
        new THREE.PlaneGeometry(width, height),
        new THREE.MeshBasicMaterial({ color: new THREE.Color(color).multiplyScalar(intensity), side: THREE.DoubleSide }),
      );
      light.position.set(...position);
      light.lookAt(0, 0, 0);
      studio.add(light);
    };

    panel(5, 7, [-5, 3, 4], 0xfff0d9, 2.3);
    panel(7, 3, [0, 6, 1], 0xffffff, 2.7);
    panel(1.2, 6, [5, 1, 2], 0xffecd2, 2.2);
    panel(5, 4, [0, 1, -6], 0xffc899, 1.5);

    const generator = new THREE.PMREMGenerator(this.renderer);
    const environment = generator.fromScene(studio, 0.055);
    generator.dispose();
    studio.traverse(object => {
      if (object instanceof THREE.Mesh) {
        object.geometry.dispose();
        (object.material as THREE.Material).dispose();
      }
    });
    return environment;
  }

  private lathe(profile: [number, number][], material: THREE.Material, segments = 96): THREE.Mesh {
    return new THREE.Mesh(new THREE.LatheGeometry(profile.map(([r, y]) => new THREE.Vector2(r, y)), segments), material);
  }

  private buildCup(): void {
    // The profile returns down the inside of the vessel to form the hollow ceramic shell.
    const body = this.lathe([
      [0, -0.83], [0.52, -0.83], [0.61, -0.82], [0.66, -0.78], [0.69, -0.7],
      [0.73, -0.58], [0.83, -0.42], [0.94, -0.2], [1.02, 0.03], [1.08, 0.28],
      [1.12, 0.5], [1.15, 0.65], [1.15, 0.71], [1.13, 0.735], [1.10, 0.73],
      [1.075, 0.7], [1.068, 0.66], [1.04, 0.49], [0.99, 0.28], [0.94, 0.05],
      [0.87, -0.16], [0.79, -0.36], [0.69, -0.51], [0.54, -0.6], [0, -0.6],
    ], this.ceramic);

    const porcelain = new THREE.MeshPhysicalMaterial({ color: 0xe8ddc6, roughness: 0.27, clearcoat: 0.7, envMapIntensity: 0.7 });
    const saucer = this.lathe([
      [0, -1.02], [0.60, -1.02], [0.73, -1.06], [0.94, -1.07], [1.35, -1.06],
      [1.60, -1.01], [1.76, -0.91], [1.79, -0.88], [1.78, -0.83], [1.73, -0.80],
      [1.60, -0.87], [1.35, -0.92], [0.92, -0.88], [0.72, -0.82], [0, -0.82],
    ], porcelain);

    const saucerEdge = new THREE.Mesh(new THREE.TorusGeometry(1.74, 0.015, 12, 100), this.ceramic);
    saucerEdge.rotation.x = -Math.PI / 2;
    saucerEdge.position.y = -0.83;

    const handleCurve = new THREE.CatmullRomCurve3([
      new THREE.Vector3(1.02, 0.36, 0), new THREE.Vector3(1.37, 0.43, 0),
      new THREE.Vector3(1.72, 0.26, 0), new THREE.Vector3(1.79, -0.05, 0),
      new THREE.Vector3(1.55, -0.40, 0), new THREE.Vector3(1.21, -0.49, 0),
      new THREE.Vector3(0.86, -0.38, 0),
    ]);
    const handle = new THREE.Mesh(new THREE.TubeGeometry(handleCurve, 64, 0.13, 20, false), this.ceramic);

    const rim = new THREE.Mesh(new THREE.TorusGeometry(1.119, 0.022, 12, 100), porcelain);
    rim.rotation.x = -Math.PI / 2;
    rim.position.y = 0.722;

    const liquid = new THREE.Mesh(new THREE.CircleGeometry(1.078, 100), this.coffee);
    liquid.rotation.x = -Math.PI / 2;
    liquid.position.y = 0.655;

    const labelMaterial = new THREE.MeshBasicMaterial({ map: this.createLabelTexture(), transparent: true, alphaTest: 0.02, depthWrite: false });
    const labelProfile = [[0.895, -0.31], [0.952, -0.2], [1.032, 0.03], [1.063, 0.15]];
    const label = new THREE.Mesh(new THREE.LatheGeometry(labelProfile.map(([r, y]) => new THREE.Vector2(r, y)), 48, -0.66, 1.32), labelMaterial);

    const steamMesh = new THREE.Mesh(new THREE.PlaneGeometry(1.55, 1.65), this.steam);
    steamMesh.position.set(0, 1.46, 0.12);

    const shadowMaterial = new THREE.MeshBasicMaterial({ map: this.createShadowTexture(), transparent: true, opacity: 0.55, depthWrite: false });
    const shadow = new THREE.Mesh(new THREE.PlaneGeometry(4.5, 3.5), shadowMaterial);
    shadow.rotation.x = -Math.PI / 2;
    shadow.position.y = -1.11;

    this.cup.add(shadow, saucer, saucerEdge, body, handle, rim, liquid, label, steamMesh);
  }

  private createCoffeeTexture(tones: typeof COFFEE_TONES[number]): THREE.CanvasTexture {
    const canvas = document.createElement('canvas');
    canvas.width = canvas.height = 512;
    const ctx = canvas.getContext('2d')!;
    const gradient = ctx.createRadialGradient(246, 230, 35, 256, 256, 280);
    gradient.addColorStop(0, tones.center);
    gradient.addColorStop(0.72, tones.middle);
    gradient.addColorStop(1, tones.edge);
    ctx.fillStyle = gradient;
    ctx.fillRect(0, 0, 512, 512);

    // A few irregular ribbons of crema and thousands of tiny variations in the microfoam.
    let seed = 32;
    const random = (): number => {
      seed = (seed * 16807) % 2147483647;
      return (seed - 1) / 2147483646;
    };
    ctx.lineWidth = 2;
    for (let i = 0; i < 46; i++) {
      ctx.beginPath();
      const radius = 210 + random() * 37;
      const angle = random() * Math.PI * 2;
      ctx.strokeStyle = i % 2 ? '#f5d7a326' : '#38231524';
      ctx.arc(256 + (random() - 0.5) * 12, 256, radius, angle, angle + 0.18 + random() * 1.4);
      ctx.stroke();
    }
    for (let i = 0; i < 3600; i++) {
      const x = random() * 512;
      const y = random() * 512;
      ctx.fillStyle = i % 2 ? 'rgba(255,246,226,0.055)' : 'rgba(60,37,16,0.055)';
      ctx.fillRect(x, y, 0.7 + random() * 1.5, 0.7 + random() * 1.5);
    }

    ctx.save();
    ctx.translate(256, 256);
    ctx.rotate(-0.09);
    ctx.translate(-256, -256);
    ctx.lineCap = 'round';
    ctx.lineJoin = 'round';
    ctx.strokeStyle = tones.foam;
    ctx.fillStyle = tones.foam;

    // Pour a rosetta from nested, feathered leaves and a small heart.
    for (let i = 0; i < 7; i++) {
      const y = 178 + i * 26;
      const width = 48 + Math.sin((i + 1) / 8 * Math.PI) * 72;
      ctx.lineWidth = 12 - i * 0.65;
      ctx.beginPath();
      ctx.moveTo(256, y + 24);
      ctx.bezierCurveTo(236, y + 5, 256 - width, y + 17, 256 - width, y - 9);
      ctx.bezierCurveTo(256 - width, y - 27, 235 - width * 0.28, y - 26, 247, y - 10);
      ctx.stroke();
      ctx.beginPath();
      ctx.moveTo(256, y + 24);
      ctx.bezierCurveTo(276, y + 5, 256 + width, y + 17, 256 + width, y - 9);
      ctx.bezierCurveTo(256 + width, y - 27, 277 + width * 0.28, y - 26, 265, y - 10);
      ctx.stroke();
    }
    ctx.beginPath();
    ctx.moveTo(256, 181);
    ctx.bezierCurveTo(207, 155, 208, 117, 235, 117);
    ctx.bezierCurveTo(247, 117, 253, 125, 256, 133);
    ctx.bezierCurveTo(259, 125, 265, 117, 277, 117);
    ctx.bezierCurveTo(304, 117, 305, 155, 256, 181);
    ctx.fill();
    ctx.lineWidth = 8;
    ctx.beginPath();
    ctx.moveTo(256, 385);
    ctx.bezierCurveTo(246, 315, 266, 237, 256, 161);
    ctx.stroke();
    ctx.restore();

    const texture = new THREE.CanvasTexture(canvas);
    texture.colorSpace = THREE.SRGBColorSpace;
    texture.anisotropy = 4;
    this.textures.push(texture);
    return texture;
  }

  private createLabelTexture(): THREE.CanvasTexture {
    const canvas = document.createElement('canvas');
    canvas.width = 512;
    canvas.height = 256;
    const ctx = canvas.getContext('2d')!;
    ctx.textAlign = 'center';
    ctx.textBaseline = 'middle';
    ctx.fillStyle = '#f5ebd6';
    ctx.font = 'bold 88px Georgia';
    ctx.fillText('slow bean.', 256, 123);
    ctx.font = '22px Arial';
    ctx.fillText('S P E C I A L T Y  C O F F E E', 256, 185);
    const texture = new THREE.CanvasTexture(canvas);
    texture.colorSpace = THREE.SRGBColorSpace;
    this.textures.push(texture);
    return texture;
  }

  private createShadowTexture(): THREE.CanvasTexture {
    const canvas = document.createElement('canvas');
    canvas.width = canvas.height = 128;
    const ctx = canvas.getContext('2d')!;
    const shadow = ctx.createRadialGradient(64, 64, 4, 64, 64, 64);
    shadow.addColorStop(0, 'rgba(56,34,19,0.5)');
    shadow.addColorStop(0.62, 'rgba(56,34,19,0.18)');
    shadow.addColorStop(1, 'rgba(56,34,19,0)');
    ctx.fillStyle = shadow;
    ctx.fillRect(0, 0, 128, 128);
    const texture = new THREE.CanvasTexture(canvas);
    this.textures.push(texture);
    return texture;
  }

  private createSteamMaterial(): THREE.ShaderMaterial {
    return new THREE.ShaderMaterial({
      transparent: true,
      depthWrite: false,
      side: THREE.DoubleSide,
      uniforms: { time: { value: 0 } },
      vertexShader: `varying vec2 vUv;
        void main() {
          vUv = uv;
          gl_Position = projectionMatrix * modelViewMatrix * vec4(position, 1.0);
        }`,
      fragmentShader: `varying vec2 vUv;
        uniform float time;
        void main() {
          float y = vUv.y;
          float curve = 0.48 + sin(y * 8.0 - time * 0.7) * 0.12 * y;
          float second = 0.62 + sin(y * 11.0 - time * 0.48) * 0.12 * y;
          float width = 0.045 + y * 0.075;
          float distanceA = (vUv.x - curve) / width;
          float distanceB = (vUv.x - second) / (width * 0.7);
          float firstWisp = exp(-distanceA * distanceA);
          float secondWisp = exp(-distanceB * distanceB);
          float fade = smoothstep(0.0, 0.17, y) * (1.0 - smoothstep(0.55, 1.0, y));
          float swirl = 0.7 + 0.3 * sin(y * 19.0 - time + vUv.x * 16.0);
          gl_FragColor = vec4(1.0, 0.98, 0.93, (firstWisp * 0.36 + secondWisp * 0.2) * fade * swirl);
          #include <colorspace_fragment>
        }`,
    });
  }

  private buildBeans(): void {
    const geometry = new THREE.SphereGeometry(1, 48, 32);
    const positions = geometry.getAttribute('position');
    for (let i = 0; i < positions.count; i++) {
      const x = positions.getX(i);
      const y = positions.getY(i);
      const z = positions.getZ(i);
      const center = 0.15 * Math.sin(x * 2.4);
      const indentation = Math.exp(-Math.pow((z - center) / 0.13, 2)) * 0.061 * Math.max(0, y);
      positions.setXYZ(i, x * 0.32, y * 0.17 - indentation, z * 0.215);
    }
    geometry.computeVertexNormals();

    const seamPoints: THREE.Vector3[] = [];
    for (let i = 0; i <= 18; i++) {
      const x = -0.83 + (i / 18) * 1.66;
      const z = 0.15 * Math.sin(x * 2.4);
      const y = Math.sqrt(Math.max(0, 1 - x * x - z * z));
      seamPoints.push(new THREE.Vector3(x * 0.32, y * 0.109 + 0.004, z * 0.215));
    }
    const seam = new THREE.TubeGeometry(new THREE.CatmullRomCurve3(seamPoints), 32, 0.009, 8, false);
    const seamMaterial = new THREE.MeshStandardMaterial({ color: 0x2e1a10, roughness: 0.88 });
    const beanMaterials = [0x623618, 0x794b28, 0x4a2818].map(color => new THREE.MeshPhysicalMaterial({ color, roughness: 0.56, clearcoat: 0.12, envMapIntensity: 0.53 }));

    for (let i = 0; i < 12; i++) {
      const object = new THREE.Group();
      object.add(new THREE.Mesh(geometry, beanMaterials[i % beanMaterials.length]), new THREE.Mesh(seam, seamMaterial));
      object.scale.setScalar(0.64 + (i % 4) * 0.13);
      const angle = i / 12 * 2 * Math.PI + 0.27;
      this.beans.push({ object, angle, radius: 2.03 + (i % 3) * 0.26, phase: i * 1.67 });
      this.assembly.add(object);
    }
  }

  private readonly resize = (): void => {
    this.viewportWidth = window.innerWidth;
    this.viewportHeight = window.innerHeight;
    this.camera.aspect = this.viewportWidth / this.viewportHeight;
    this.camera.updateProjectionMatrix();
    this.renderer.setPixelRatio(Math.min(window.devicePixelRatio, 1.65));
    this.renderer.setSize(this.viewportWidth, this.viewportHeight, false);
  };

  private readonly onPointerMove = (event: PointerEvent): void => {
    if (event.pointerType !== 'mouse') return;
    this.pointer.set(event.clientX / this.viewportWidth * 2 - 1, 1 - event.clientY / this.viewportHeight * 2);
  };

  private readonly resetPointer = (): void => { this.pointer.set(0, 0); };

  private readonly animate = (time: number): void => {
    const delta = this.previousTime ? Math.min((time - this.previousTime) / 1000, 0.05) : 1 / 60;
    this.previousTime = time;
    this.frame = requestAnimationFrame(this.animate);
    if (!this.paused) this.elapsed += delta;

    const position = this.progress * (POSES.length - 1);
    const index = Math.min(Math.floor(position), POSES.length - 2);
    const fraction = THREE.MathUtils.smoothstep(position - index, 0, 1);
    const from = POSES[index];
    const to = POSES[index + 1];
    const ease = this.paused ? 1 : 1 - Math.exp(-delta * 6);

    for (const key of Object.keys(this.current) as (keyof ScenePose)[]) {
      const target = THREE.MathUtils.lerp(from[key], to[key], fraction);
      this.current[key] = THREE.MathUtils.lerp(this.current[key], target, ease);
    }

    if (this.paused) this.smoothPointer.set(0, 0);
    else this.smoothPointer.lerp(this.pointer, 1 - Math.exp(-delta * 4));

    const worldHeight = 2 * Math.tan(THREE.MathUtils.degToRad(this.camera.fov / 2)) * this.camera.position.z;
    const worldWidth = worldHeight * this.camera.aspect;
    const mobile = this.viewportWidth <= 650;
    const compactMobile = this.viewportHeight <= 730;
    const mobileScale = compactMobile ? 0.46 : 0.68;
    const scale = mobile
      ? Math.min(worldWidth / 5.6, mobileScale) * this.current.scale
      : Math.min(worldWidth / 8.5, 1.25) * this.current.scale;

    this.assembly.position.set(
      mobile ? 0 : this.current.x * worldWidth,
      mobile ? -worldHeight * (compactMobile ? 0.32 : 0.28) : this.current.y * worldHeight + Math.sin(this.elapsed * 0.7) * 0.05,
      0,
    );
    this.assembly.scale.setScalar(scale);
    this.assembly.rotation.set(this.smoothPointer.y * 0.075, this.smoothPointer.x * 0.12, 0);
    this.cup.rotation.set(
      this.current.rx + Math.sin(this.elapsed * 0.6) * 0.035,
      this.current.ry + Math.sin(this.elapsed * 0.37) * 0.16,
      this.current.rz,
    );

    for (const bean of this.beans) {
      const angle = bean.angle + this.progress * 2.7 + this.elapsed * 0.065;
      const radius = bean.radius * this.current.scatter;
      bean.object.position.set(Math.cos(angle) * radius, Math.sin(angle) * radius * 0.71 + 0.05, Math.sin(angle * 1.7 + bean.phase) * 0.55);
      bean.object.rotation.set(bean.phase + this.elapsed * 0.14, angle + this.progress * 5, bean.phase * 0.8 + this.elapsed * 0.1);
    }

    this.steam.uniforms['time'].value = this.elapsed;
    this.ceramic.color.lerp(this.targetColor, ease);
    this.renderer.render(this.scene, this.camera);
  };
}
