declare module "*.css";

declare module "svg-pan-zoom" {
  interface SvgPanZoomOptions {
    zoomEnabled?: boolean;
    fit?: boolean;
    center?: boolean;
    minZoom?: number;
    maxZoom?: number;
  }

  interface SvgPanZoomInstance {
    destroy(): void;
    resize(): void;
    fit(): void;
    center(): void;
  }

  function svgPanZoom(
    elementOrSelector: string | HTMLElement | SVGElement,
    options?: SvgPanZoomOptions,
  ): SvgPanZoomInstance;

  export default svgPanZoom;
}