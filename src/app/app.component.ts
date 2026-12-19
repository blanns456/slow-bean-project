import { AfterViewInit, Component, ElementRef, OnDestroy, ViewChild, signal } from '@angular/core';
import { CoffeeScene } from './coffee-scene';

@Component({
  selector: 'app-root',
  templateUrl: './app.component.html',
  styleUrl: './app.component.css',
})
export class AppComponent implements AfterViewInit, OnDestroy {
  @ViewChild('stage') private stage!: ElementRef<HTMLCanvasElement>;

  readonly chapters = [
    { id: 'home', title: 'Home' },
    { id: 'coffee', title: 'Our coffee' },
    { id: 'menu', title: 'Menu' },
    { id: 'visit', title: 'Visit' },
  ];

  readonly drinks = [
    { name: 'House latte', price: 150, description: 'Our signature espresso, silky steamed milk and a little latte art.', preview: '#bc8953', cupColor: '#31564d' },
    { name: 'Dark mocha', price: 175, description: 'Rich espresso, dark chocolate and velvety milk.', preview: '#684131', cupColor: '#8b4935' },
    { name: 'Matcha latte', price: 185, description: 'Earthy green tea whisked smooth with creamy milk.', preview: '#88995b', cupColor: '#b3ac70' },
  ];

  readonly activeChapter = signal(0);
  readonly progress = signal(0);
  readonly selectedDrink = signal(0);
  readonly paused = signal(false);
  readonly webglAvailable = signal(true);
  private scene?: CoffeeScene;
  private observer?: IntersectionObserver;
  private sections: HTMLElement[] = [];
  private motionPreference = window.matchMedia('(prefers-reduced-motion: reduce)');

  ngAfterViewInit(): void {
    this.sections = this.chapters.map(chapter => document.getElementById(chapter.id)!);
    this.paused.set(this.motionPreference.matches);

    try {
      this.scene = new CoffeeScene(this.stage.nativeElement);
      this.scene.setPaused(this.paused());
    } catch (error) {
      this.webglAvailable.set(false);
      console.warn('WebGL is unavailable. Showing the static coffee cup.', error);
    }

    this.observer = new IntersectionObserver(entries => {
      for (const entry of entries) {
        entry.target.classList.toggle('is-visible', entry.isIntersecting);
      }
    }, { threshold: 0.18 });

    for (const section of this.sections) this.observer.observe(section);

    window.addEventListener('scroll', this.updateScroll, { passive: true });
    window.addEventListener('resize', this.updateScroll, { passive: true });
    this.motionPreference.addEventListener('change', this.updateMotionPreference);
    this.updateScroll();
  }

  toggleMotion(): void {
    this.paused.update(value => !value);
    this.scene?.setPaused(this.paused());
  }

  selectDrink(index: number): void {
    this.selectedDrink.set(index);
    this.scene?.setDrink(index, this.drinks[index].cupColor);
  }

  ngOnDestroy(): void {
    this.observer?.disconnect();
    this.scene?.dispose();
    window.removeEventListener('scroll', this.updateScroll);
    window.removeEventListener('resize', this.updateScroll);
    this.motionPreference.removeEventListener('change', this.updateMotionPreference);
  }

  private readonly updateMotionPreference = (event: MediaQueryListEvent): void => {
    this.paused.set(event.matches);
    this.scene?.setPaused(event.matches);
  };

  private readonly updateScroll = (): void => {
    const scroll = window.scrollY;
    const last = this.sections[this.sections.length - 1].offsetTop;
    const ratio = last > 0 ? Math.min(1, Math.max(0, scroll / last)) : 0;
    let chapter = 0;

    for (let index = 1; index < this.sections.length; index++) {
      if (scroll >= (this.sections[index - 1].offsetTop + this.sections[index].offsetTop) / 2) {
        chapter = index;
      }
    }

    this.activeChapter.set(chapter);
    this.progress.set(ratio);
    this.scene?.setProgress(ratio);
  };
}
